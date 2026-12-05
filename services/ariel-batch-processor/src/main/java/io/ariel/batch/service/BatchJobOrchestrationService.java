package io.ariel.batch.service;

import io.ariel.batch.job.ArielBatchJobsConfig;
import io.ariel.common.context.RequestContextHolder;
import io.ariel.common.domain.BatchJobExecutionDto;
import io.ariel.common.domain.BatchJobLaunchRequest;
import io.ariel.common.domain.BulkTransactionItem;
import io.ariel.common.domain.TenantSettlementSummaryDto;
import io.ariel.common.error.ArielBusinessException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Gatherers;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * Orchestrates high-throughput batch staging (using Java 25 {@code Gatherers.windowFixed}),
 * partitioned Spring Batch 6 job launching, checkpointed status inspection, and EOD settlement queries.
 */
@Service
public class BatchJobOrchestrationService {

    private static final int STAGING_MICRO_BATCH_SIZE = 2_000;

    private static final String STAGE_SQL = """
            INSERT INTO batch_staging_items (
                batch_id, partition_bucket, item_id, tenant_id, account_id,
                counterparty_id, amount, currency, region, risk_score, occurred_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final Map<String, Job> registeredJobs;
    private final JobOperator jobOperator;
    private final JobRepository jobRepository;
    private final JdbcTemplate jdbcTemplate;

    public BatchJobOrchestrationService(
            Map<String, Job> registeredJobs,
            JobOperator jobOperator,
            JobRepository jobRepository,
            JdbcTemplate jdbcTemplate
    ) {
        this.registeredJobs = registeredJobs;
        this.jobOperator = jobOperator;
        this.jobRepository = jobRepository;
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Stages bulk items across deterministic hash buckets using Java 25 Stream Gatherers
     * ({@code Gatherers.windowFixed}) for bulk JDBC writes.
     */
    public int stageBulkItems(String batchId, int partitionCount, List<BulkTransactionItem> items) {
        if (items == null || items.isEmpty()) {
            return 0;
        }
        int buckets = Math.max(1, partitionCount);

        List<List<BulkTransactionItem>> windows = items.stream()
                .gather(Gatherers.windowFixed(STAGING_MICRO_BATCH_SIZE))
                .toList();

        int totalStaged = 0;
        for (List<BulkTransactionItem> window : windows) {
            jdbcTemplate.batchUpdate(
                    STAGE_SQL,
                    window,
                    window.size(),
                    (ps, item) -> {
                        String keySource = item.accountId() != null ? item.accountId() : item.itemId();
                        int bucket = keySource == null ? 0 : Math.floorMod(keySource.hashCode(), buckets);
                        Instant ts = item.occurredAt() != null ? item.occurredAt() : Instant.now();

                        ps.setString(1, batchId);
                        ps.setInt(2, bucket);
                        ps.setString(3, item.itemId() != null ? item.itemId() : UUID.randomUUID().toString());
                        ps.setString(4, item.tenantId() != null ? item.tenantId() : "default-tenant");
                        ps.setString(5, item.accountId() != null ? item.accountId() : "");
                        ps.setString(6, item.counterpartyId() != null ? item.counterpartyId() : "unknown-counterparty");
                        ps.setBigDecimal(7, item.amount());
                        ps.setString(8, item.currency() != null ? item.currency() : "USD");
                        ps.setString(9, item.region() != null ? item.region() : "US-EAST");
                        ps.setDouble(10, item.riskScore());
                        ps.setTimestamp(11, Timestamp.from(ts));
                    }
            );
            totalStaged += window.size();
        }
        return totalStaged;
    }

    public BatchJobExecutionDto launchJob(BatchJobLaunchRequest request) {
        Job targetJob = registeredJobs.get(request.jobName());
        if (targetJob == null) {
            throw new ArielBusinessException(
                    HttpStatus.BAD_REQUEST,
                    "UNKNOWN_BATCH_JOB",
                    "Unsupported batch job '" + request.jobName() + "'. Available jobs: " + registeredJobs.keySet()
            );
        }

        var ctx = RequestContextHolder.current();
        String batchId = request.parameters().getOrDefault("batchId", ctx.idempotencyKey());

        if (ArielBatchJobsConfig.BULK_INGESTION_JOB.equals(request.jobName()) && !request.inlineItems().isEmpty()) {
            stageBulkItems(batchId, request.partitionCount(), request.inlineItems());
        }

        JobParametersBuilder paramsBuilder = new JobParametersBuilder()
                .addString("batchId", batchId)
                .addString("correlationId", ctx.correlationId())
                .addString("tenantId", ctx.tenantId())
                .addLong("chunkSize", (long) request.chunkSize())
                .addLong("partitionCount", (long) request.partitionCount())
                .addLong("launchNanos", System.nanoTime());

        if (request.settlementDate() != null && !request.settlementDate().isBlank()) {
            paramsBuilder.addString("settlementDate", request.settlementDate());
        }
        if (request.parameters().containsKey("cutoffEpochMillis")) {
            paramsBuilder.addLong("cutoffEpochMillis", Long.parseLong(request.parameters().get("cutoffEpochMillis")));
        }

        JobParameters jobParameters = paramsBuilder.toJobParameters();
        try {
            JobExecution execution = jobOperator.start(targetJob, jobParameters);
            return toExecutionDto(execution);
        } catch (Exception e) {
            throw new ArielBusinessException(
                    HttpStatus.CONFLICT,
                    "BATCH_JOB_LAUNCH_FAILED",
                    "Failed to execute batch job " + request.jobName() + ": " + e.getMessage()
            );
        }
    }

    public BatchJobExecutionDto getExecution(long executionId) {
        final JobExecution execution;
        try {
            execution = jobRepository.getJobExecution(executionId);
        } catch (org.springframework.dao.EmptyResultDataAccessException _) {
            throw new ArielBusinessException(
                    HttpStatus.NOT_FOUND,
                    "BATCH_EXECUTION_NOT_FOUND",
                    "No batch execution found with id: " + executionId
            );
        }
        if (execution == null) {
            throw new ArielBusinessException(
                    HttpStatus.NOT_FOUND,
                    "BATCH_EXECUTION_NOT_FOUND",
                    "No batch execution found with id: " + executionId
            );
        }
        return toExecutionDto(execution);
    }

    public List<TenantSettlementSummaryDto> getSettlementReports(String settlementDate) {
        return jdbcTemplate.query(
                """
                SELECT settlement_id, settlement_date, tenant_id, settled_count,
                       total_settled_volume, average_risk_score, discrepancy_count, generated_at
                FROM tenant_settlement_reports
                WHERE settlement_date = ?
                ORDER BY tenant_id ASC
                """,
                (rs, _) -> new TenantSettlementSummaryDto(
                        rs.getString("settlement_id"),
                        rs.getString("settlement_date"),
                        rs.getString("tenant_id"),
                        rs.getLong("settled_count"),
                        rs.getBigDecimal("total_settled_volume"),
                        rs.getDouble("average_risk_score"),
                        rs.getLong("discrepancy_count"),
                        rs.getTimestamp("generated_at").toInstant()
                ),
                settlementDate
        );
    }

    public long countDeadLettersForBatch(String batchId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM batch_dead_letters WHERE batch_id = ?",
                Long.class,
                batchId
        );
        return count == null ? 0L : count;
    }

    private BatchJobExecutionDto toExecutionDto(JobExecution execution) {
        Collection<StepExecution> allSteps = execution.getStepExecutions();
        List<StepExecution> partitionWorkerSteps = allSteps.stream()
                .filter(se -> se.getStepName().contains(":partition-"))
                .toList();

        Collection<StepExecution> metricSteps = partitionWorkerSteps.isEmpty() ? allSteps : partitionWorkerSteps;
        int partitionsExecuted = partitionWorkerSteps.isEmpty() ? Math.max(1, allSteps.size()) : partitionWorkerSteps.size();

        long readCount = metricSteps.stream().mapToLong(StepExecution::getReadCount).sum();
        long writeCount = metricSteps.stream().mapToLong(StepExecution::getWriteCount).sum();
        long skipCount = metricSteps.stream().mapToLong(StepExecution::getSkipCount).sum();

        Instant startedAt = execution.getStartTime() != null
                ? execution.getStartTime().toInstant(ZoneOffset.UTC)
                : Instant.now();
        Instant completedAt = execution.getEndTime() != null
                ? execution.getEndTime().toInstant(ZoneOffset.UTC)
                : null;
        long durationMs = completedAt != null
                ? Math.max(0L, Duration.between(startedAt, completedAt).toMillis())
                : 0L;

        JobParameters params = execution.getJobParameters();
        String corrId = params.getString("correlationId", RequestContextHolder.current().correlationId());
        String tenantId = params.getString("tenantId", RequestContextHolder.current().tenantId());

        return new BatchJobExecutionDto(
                execution.getId(),
                execution.getJobInstance().getJobName(),
                corrId,
                tenantId,
                execution.getStatus().name(),
                execution.getExitStatus().getExitCode(),
                readCount,
                writeCount,
                skipCount,
                partitionsExecuted,
                durationMs,
                startedAt,
                completedAt
        );
    }
}
