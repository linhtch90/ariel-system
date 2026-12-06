package io.ariel.chaos;

import io.ariel.batch.BatchProcessorApplication;
import io.ariel.batch.job.ArielBatchJobsConfig;
import io.ariel.batch.service.BatchJobOrchestrationService;
import io.ariel.common.context.RequestContext;
import io.ariel.common.context.RequestContextHolder;
import io.ariel.common.domain.BatchJobExecutionDto;
import io.ariel.common.domain.BatchJobLaunchRequest;
import io.ariel.common.domain.BulkTransactionItem;
import io.ariel.common.domain.TenantSettlementSummaryDto;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * High-Volume Batch Processing Benchmark executing 50,000 bulk transaction records
 * across 8 concurrent Java 25 Virtual Thread partitions using Keyset Seek Pagination
 * and bulk JDBC writes, followed by parallel StructuredTaskScope EOD Settlement Reconciliation.
 */
@SpringBootTest(
        classes = BatchProcessorApplication.class,
        properties = {
                "management.otlp.metrics.export.enabled=false",
                "spring.batch.job.enabled=false",
                "spring.datasource.url=jdbc:h2:mem:ariel_batch_bench;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
                "spring.batch.jdbc.initialize-schema=always",
                "spring.flyway.locations=classpath:db/batch-migration",
                "spring.flyway.table=flyway_batch_schema_history",
                "ariel.batch.default-partition-count=8",
                "ariel.batch.default-chunk-size=1000",
                "ariel.batch.skip-limit=1000"
        }
)
class HighVolumeBatchProcessingBenchmarkTest {

    private static final Logger log = LoggerFactory.getLogger(HighVolumeBatchProcessingBenchmarkTest.class);

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoBean
    private StringRedisTemplate redisTemplate;

    @Autowired
    private BatchJobOrchestrationService orchestrationService;

    @Test
    void processes50000BulkRecordsAcross8VirtualThreadPartitionsAndReconcilesSettlementsAtHighSpeed() throws Exception {
        int totalValidRecords = 50_000;
        int injectedPoisonPills = 20;
        String batchId = "bench-batch-50k";
        Instant timestamp = Instant.parse("2026-12-06T02:00:00Z");

        List<BulkTransactionItem> dataset = new ArrayList<>(totalValidRecords + injectedPoisonPills);
        for (int i = 1; i <= totalValidRecords; i++) {
            dataset.add(new BulkTransactionItem(
                    "bench-item-" + i,
                    "tenant-scale-" + (i % 5),
                    "acc-scale-" + (i % 1_000),
                    "merchant-settlement-hq",
                    new BigDecimal("25.00"),
                    "USD",
                    "US-EAST",
                    0.03,
                    timestamp
            ));
            if (i % 2_500 == 0) {
                dataset.add(new BulkTransactionItem(
                        "poison-item-" + i,
                        "tenant-scale-0",
                        "acc-corrupt",
                        "merchant-settlement-hq",
                        new BigDecimal("-999.00"),
                        "USD",
                        "SANCTIONED_REGION",
                        0.99,
                        timestamp
                ));
            }
        }

        // 1. Stage 50,020 records using Stream.gather(Gatherers.windowFixed(2000))
        long stageStartNanos = System.nanoTime();
        int stagedCount = orchestrationService.stageBulkItems(batchId, 8, dataset);
        long stageDurationMs = Math.max(1L, Duration.ofNanos(System.nanoTime() - stageStartNanos).toMillis());

        // 2. Run 8-way Partitioned Spring Batch 6 Job on Java 25 Virtual Threads
        var ctx = new RequestContext("corr-batch-bench", "tenant-ops", batchId, Instant.now());
        long jobStartNanos = System.nanoTime();
        BatchJobExecutionDto bulkExec = RequestContextHolder.callWith(ctx, () ->
                orchestrationService.launchJob(new BatchJobLaunchRequest(
                        ArielBatchJobsConfig.BULK_INGESTION_JOB,
                        "2026-12-06",
                        8,
                        1_000,
                        List.of(),
                        Map.of("batchId", batchId)
                ))
        );
        long jobDurationMs = Math.max(1L, Duration.ofNanos(System.nanoTime() - jobStartNanos).toMillis());
        long recordsPerSec = (totalValidRecords * 1_000L) / jobDurationMs;

        // 3. Run Parallel StructuredTaskScope EOD Settlement Reconciliation across all 5 tenants
        long reconStartNanos = System.nanoTime();
        BatchJobExecutionDto reconExec = RequestContextHolder.callWith(ctx, () ->
                orchestrationService.launchJob(new BatchJobLaunchRequest(
                        ArielBatchJobsConfig.DAILY_SETTLEMENT_JOB,
                        "2026-12-06",
                        8,
                        1_000,
                        List.of(),
                        Map.of()
                ))
        );
        long reconDurationMs = Math.max(1L, Duration.ofNanos(System.nanoTime() - reconStartNanos).toMillis());
        List<TenantSettlementSummaryDto> reports = orchestrationService.getSettlementReports("2026-12-06");

        log.info("=== HIGH-PERFORMANCE BATCH BENCHMARK (50,000 Valid + 20 Poison Pills across 8 Virtual Thread Partitions) ===");
        log.info("Bulk Staging Time       : {} ms ({} items staged via Gatherers.windowFixed)", stageDurationMs, stagedCount);
        log.info("Partitioned Batch Time  : {} ms ({} partitions)", jobDurationMs, bulkExec.partitionsExecuted());
        log.info("Batch Processing Speed  : {} records/sec", recordsPerSec);
        log.info("EOD Reconciliation Time : {} ms across {} tenants", reconDurationMs, reports.size());

        assertThat(bulkExec.status()).isEqualTo("COMPLETED");
        assertThat(bulkExec.recordsWritten()).isEqualTo(totalValidRecords);
        assertThat(bulkExec.recordsSkipped()).isEqualTo(injectedPoisonPills);
        assertThat(bulkExec.partitionsExecuted()).isEqualTo(8);
        assertThat(orchestrationService.countDeadLettersForBatch(batchId)).isEqualTo(injectedPoisonPills);

        assertThat(reconExec.status()).isEqualTo("COMPLETED");
        assertThat(reports).hasSize(5);
        long reconciledSumCount = reports.stream().mapToLong(TenantSettlementSummaryDto::settledCount).sum();
        assertThat(reconciledSumCount).isEqualTo(totalValidRecords);
        assertThat(recordsPerSec).isGreaterThan(1_000L);
    }
}
