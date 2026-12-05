package io.ariel.batch.web;

import io.ariel.batch.job.ArielBatchJobsConfig;
import io.ariel.batch.service.BatchJobOrchestrationService;
import io.ariel.common.context.RequestContextHolder;
import io.ariel.common.domain.BatchJobLaunchRequest;
import io.ariel.common.domain.BulkTransactionItem;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "management.otlp.metrics.export.enabled=false",
        "ariel.batch.default-partition-count=8",
        "ariel.batch.default-chunk-size=50"
})
@AutoConfigureMockMvc
class BatchJobsAndControllerIntegrationTest {

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoBean
    private StringRedisTemplate redisTemplate;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private BatchJobOrchestrationService orchestrationService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private JsonMapper jsonMapper;

    @Test
    void runsPartitionedBulkIngestionQuarantinesPoisonPillsAndReconcilesEndOfDaySettlement() throws Exception {
        String batchId = "batch-it-20261206";
        List<BulkTransactionItem> items = new ArrayList<>();
        Instant now = Instant.parse("2026-12-06T01:00:00Z");

        // 240 valid items across 2 tenants
        for (int i = 1; i <= 240; i++) {
            String tenant = (i % 2 == 0) ? "tenant-alpha" : "tenant-beta";
            double risk = (i % 20 == 0) ? 0.65 : 0.04; // 12 high-risk (>=0.55) items
            items.add(new BulkTransactionItem(
                    "bulk-tx-" + i,
                    tenant,
                    "acc-" + (i % 30),
                    "merch-global",
                    new BigDecimal("100.00"),
                    "USD",
                    "US-EAST",
                    risk,
                    now
            ));
        }

        // Inject 5 poison-pill items (negative amount, sanctioned region, riskScore >= 0.85)
        items.add(new BulkTransactionItem("bad-1", "tenant-alpha", "acc-1", "m-1", new BigDecimal("-50.00"), "USD", "US-EAST", 0.02, now));
        items.add(new BulkTransactionItem("bad-2", "tenant-alpha", "acc-2", "m-1", new BigDecimal("100.00"), "USD", "SANCTIONED_REGION", 0.02, now));
        items.add(new BulkTransactionItem("bad-3", "tenant-beta", "acc-3", "m-1", new BigDecimal("100.00"), "USD", "US-EAST", 0.96, now));
        items.add(new BulkTransactionItem("bad-4", "tenant-beta", "", "m-1", new BigDecimal("100.00"), "USD", "US-EAST", 0.02, now));
        items.add(new BulkTransactionItem("bad-5", "tenant-alpha", "acc-5", "m-1", new BigDecimal("9999999.00"), "USD", "US-EAST", 0.02, now));

        BatchJobLaunchRequest launchReq = new BatchJobLaunchRequest(
                ArielBatchJobsConfig.BULK_INGESTION_JOB,
                "2026-12-06",
                8,
                50,
                items,
                Map.of("batchId", batchId)
        );

        // 1. Launch partitioned bulk ingestion job over HTTP
        String responseBody = mockMvc.perform(post("/api/v1/batch/jobs/launch")
                        .header(RequestContextHolder.HEADER_TENANT_ID, "tenant-alpha")
                        .header(RequestContextHolder.HEADER_CORRELATION_ID, "corr-batch-001")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jsonMapper.writeValueAsString(launchReq)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobName").value(ArielBatchJobsConfig.BULK_INGESTION_JOB))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.recordsWritten").value(240))
                .andExpect(jsonPath("$.recordsSkipped").value(5))
                .andExpect(jsonPath("$.partitionsExecuted").value(8))
                .andReturn()
                .getResponse()
                .getContentAsString();

        var execDto = jsonMapper.readValue(responseBody, io.ariel.common.domain.BatchJobExecutionDto.class);
        assertThat(orchestrationService.countDeadLettersForBatch(batchId)).isEqualTo(5L);

        // 2. Inspect execution telemetry via GET /api/v1/batch/executions/{id}
        mockMvc.perform(get("/api/v1/batch/executions/" + execDto.executionId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executionId").value(execDto.executionId()))
                .andExpect(jsonPath("$.recordsWritten").value(240));

        // 3. Run End-of-Day Settlement Reconciliation Job over the committed ledger entries
        BatchJobLaunchRequest settlementReq = new BatchJobLaunchRequest(
                ArielBatchJobsConfig.DAILY_SETTLEMENT_JOB,
                "2026-12-06",
                8,
                100,
                List.of(),
                Map.of()
        );

        mockMvc.perform(post("/api/v1/batch/jobs/launch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jsonMapper.writeValueAsString(settlementReq)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"));

        // 4. Query EOD Settlement Reports via GET /api/v1/batch/settlements/2026-12-06
        mockMvc.perform(get("/api/v1/batch/settlements/2026-12-06"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].tenantId").value("tenant-alpha"))
                .andExpect(jsonPath("$[0].settledCount").value(120))
                .andExpect(jsonPath("$[0].totalSettledVolume").value(12000.00))
                .andExpect(jsonPath("$[0].discrepancyCount").value(12))
                .andExpect(jsonPath("$[1].tenantId").value("tenant-beta"))
                .andExpect(jsonPath("$[1].settledCount").value(120))
                .andExpect(jsonPath("$[1].discrepancyCount").value(0));
    }

    @Test
    void outboxHousekeepingJobArchivesAndPrunesOnlyAgedPublishedEvents() throws Exception {
        Instant tenDaysAgo = Instant.now().minus(Duration.ofDays(10));
        Instant oneHourAgo = Instant.now().minus(Duration.ofHours(1));

        // Seed 2 aged published rows, 1 recent published row, and 1 unpublished row
        jdbcTemplate.update(
                "INSERT INTO outbox_events VALUES (?, 'Ledger', 'tx-old-1', 'topic', '{}', 'c1', 't1', TRUE, ?, ?)",
                "ev-old-1", Timestamp.from(tenDaysAgo), Timestamp.from(tenDaysAgo)
        );
        jdbcTemplate.update(
                "INSERT INTO outbox_events VALUES (?, 'Ledger', 'tx-old-2', 'topic', '{}', 'c2', 't1', TRUE, ?, ?)",
                "ev-old-2", Timestamp.from(tenDaysAgo), Timestamp.from(tenDaysAgo)
        );
        jdbcTemplate.update(
                "INSERT INTO outbox_events VALUES (?, 'Ledger', 'tx-recent-1', 'topic', '{}', 'c3', 't1', TRUE, ?, ?)",
                "ev-recent-1", Timestamp.from(oneHourAgo), Timestamp.from(oneHourAgo)
        );
        jdbcTemplate.update(
                "INSERT INTO outbox_events VALUES (?, 'Ledger', 'tx-unpub-1', 'topic', '{}', 'c4', 't1', FALSE, ?, NULL)",
                "ev-unpub-1", Timestamp.from(tenDaysAgo)
        );

        BatchJobLaunchRequest housekeepingReq = new BatchJobLaunchRequest(
                ArielBatchJobsConfig.OUTBOX_HOUSEKEEPING_JOB,
                null,
                1,
                100,
                List.of(),
                Map.of()
        );

        mockMvc.perform(post("/api/v1/batch/jobs/launch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jsonMapper.writeValueAsString(housekeepingReq)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.recordsWritten").value(2));

        Long remainingOutbox = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_events", Long.class);
        Long archivedCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM archived_outbox_events", Long.class);

        assertThat(remainingOutbox).isEqualTo(2L); // Only recent + unpublished remain
        assertThat(archivedCount).isEqualTo(2L);   // Both 10-day-old published events archived
    }

    @Test
    void returnsRfc9457ProblemDetailsForUnknownJobOrMissingExecutionId() throws Exception {
        BatchJobLaunchRequest invalidJobReq = new BatchJobLaunchRequest(
                "nonExistentJob", null, 4, 100, List.of(), Map.of()
        );

        mockMvc.perform(post("/api/v1/batch/jobs/launch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(jsonMapper.writeValueAsString(invalidJobReq)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("UNKNOWN_BATCH_JOB"));

        mockMvc.perform(get("/api/v1/batch/executions/999999"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("BATCH_EXECUTION_NOT_FOUND"));
    }
}
