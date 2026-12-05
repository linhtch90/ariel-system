package io.ariel.batch.job;

import io.ariel.cache.TwoTierNearCache;
import io.ariel.common.domain.LedgerEntryDto;
import io.ariel.common.domain.TenantSettlementSummaryDto;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.StructuredTaskScope;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.support.TaskExecutorPartitionHandler;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Configures Project Ariel's three high-performance Spring Batch 6 jobs powered by Java 25 Virtual Threads:
 * <ol>
 *   <li>{@code bulkTransactionIngestionJob}: Partitioned keyset-seek reader + fault-tolerant skip/retry + JDBC batch writer</li>
 *   <li>{@code dailySettlementReconciliationJob}: Parallel StructuredTaskScope EOD tenant settlement &amp; discrepancy reconciliation</li>
 *   <li>{@code outboxHousekeepingJob}: Chunked archival &amp; pruning of aged published outbox events</li>
 * </ol>
 */
@Configuration
public class ArielBatchJobsConfig {

    public static final String BULK_INGESTION_JOB = "bulkTransactionIngestionJob";
    public static final String DAILY_SETTLEMENT_JOB = "dailySettlementReconciliationJob";
    public static final String OUTBOX_HOUSEKEEPING_JOB = "outboxHousekeepingJob";

    @Bean(name = "batchVirtualThreadExecutor")
    public SimpleAsyncTaskExecutor batchVirtualThreadExecutor() {
        SimpleAsyncTaskExecutor executor = new SimpleAsyncTaskExecutor("ariel-batch-vt-");
        executor.setVirtualThreads(true);
        executor.setConcurrencyLimit(64);
        return executor;
    }

    // =========================================================================
    // JOB 1: PARTITIONED BULK TRANSACTION INGESTION JOB
    // =========================================================================

    @Bean
    @StepScope
    public KeysetStagingItemReader keysetStagingItemReader(
            JdbcTemplate jdbcTemplate,
            @Value("#{jobParameters['batchId'] ?: 'default-batch'}") String batchId,
            @Value("#{stepExecutionContext['partitionBucket'] ?: 0}") int partitionBucket,
            @Value("#{jobParameters['chunkSize'] ?: 1000}") long chunkSize
    ) {
        return new KeysetStagingItemReader(jdbcTemplate, batchId, partitionBucket, (int) (chunkSize * 2));
    }

    @Bean
    public BulkTransactionItemProcessor bulkTransactionItemProcessor() {
        return new BulkTransactionItemProcessor();
    }

    @Bean
    public JdbcBatchItemWriter<LedgerEntryDto> bulkLedgerBatchWriter(javax.sql.DataSource dataSource) {
        // MERGE / ON CONFLICT safe idempotent bulk upsert (H2 PostgreSQL-mode & PostgreSQL compatible via MERGE INTO)
        String sql = """
                MERGE INTO ledger_entries (
                    transaction_id, correlation_id, tenant_id, account_id, counterparty_id,
                    amount, currency, region, risk_score, resulting_balance, committed_at
                ) KEY (transaction_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        return new JdbcBatchItemWriterBuilder<LedgerEntryDto>()
                .dataSource(dataSource)
                .sql(sql)
                .itemPreparedStatementSetter((item, ps) -> {
                    ps.setString(1, item.transactionId());
                    ps.setString(2, item.correlationId());
                    ps.setString(3, item.tenantId());
                    ps.setString(4, item.accountId());
                    ps.setString(5, item.counterpartyId());
                    ps.setBigDecimal(6, item.amount());
                    ps.setString(7, item.currency());
                    ps.setString(8, item.region());
                    ps.setDouble(9, item.riskScore());
                    ps.setBigDecimal(10, item.newBalance());
                    ps.setTimestamp(11, Timestamp.from(item.committedAt()));
                })
                .assertUpdates(false)
                .build();
    }

    @Bean
    public Step bulkIngestionWorkerStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            KeysetStagingItemReader keysetStagingItemReader,
            BulkTransactionItemProcessor processor,
            JdbcBatchItemWriter<LedgerEntryDto> bulkLedgerBatchWriter,
            BatchDeadLetterSkipListener skipListener,
            @Value("${ariel.batch.default-chunk-size:1000}") int defaultChunkSize,
            @Value("${ariel.batch.skip-limit:500}") long skipLimit
    ) {
        return new StepBuilder("bulkIngestionWorkerStep", jobRepository)
                .<io.ariel.batch.domain.StagedBatchRow, LedgerEntryDto>chunk(defaultChunkSize)
                .transactionManager(transactionManager)
                .reader(keysetStagingItemReader)
                .processor(processor)
                .writer(bulkLedgerBatchWriter)
                .faultTolerant()
                .skip(io.ariel.batch.domain.CorruptBatchItemException.class)
                .skipLimit(skipLimit)
                .skipListener(skipListener)
                .retry(TransientDataAccessException.class)
                .retryLimit(3)
                .build();
    }

    @Bean
    public Step bulkIngestionPartitionManagerStep(
            JobRepository jobRepository,
            @Qualifier("bulkIngestionWorkerStep") Step bulkIngestionWorkerStep,
            @Qualifier("batchVirtualThreadExecutor") SimpleAsyncTaskExecutor virtualThreadExecutor,
            @Value("${ariel.batch.default-partition-count:8}") int defaultPartitionCount
    ) {
        TaskExecutorPartitionHandler partitionHandler = new TaskExecutorPartitionHandler();
        partitionHandler.setStep(bulkIngestionWorkerStep);
        partitionHandler.setTaskExecutor(virtualThreadExecutor);
        partitionHandler.setGridSize(defaultPartitionCount);

        return new StepBuilder("bulkIngestionPartitionManagerStep", jobRepository)
                .partitioner("bulkIngestionWorkerStep", new BucketRangePartitioner())
                .partitionHandler(partitionHandler)
                .build();
    }

    @Bean(name = BULK_INGESTION_JOB)
    public Job bulkTransactionIngestionJob(
            JobRepository jobRepository,
            @Qualifier("bulkIngestionPartitionManagerStep") Step managerStep
    ) {
        return new JobBuilder(BULK_INGESTION_JOB, jobRepository)
                .start(managerStep)
                .build();
    }

    // =========================================================================
    // JOB 2: END-OF-DAY (EOD) TENANT SETTLEMENT & RECONCILIATION JOB
    // =========================================================================

    @Bean
    @StepScope
    public Tasklet dailySettlementReconciliationTasklet(
            JdbcTemplate jdbcTemplate,
            TwoTierNearCache nearCache,
            @Value("#{jobParameters['settlementDate'] ?: ''}") String settlementDateParam
    ) {
        return (_, _) -> {
            String settlementDate = (settlementDateParam == null || settlementDateParam.isBlank())
                    ? LocalDate.now().toString()
                    : settlementDateParam;

            List<String> distinctTenants = jdbcTemplate.queryForList(
                    "SELECT DISTINCT tenant_id FROM ledger_entries",
                    String.class
            );

            if (distinctTenants.isEmpty()) {
                return RepeatStatus.FINISHED;
            }

            // Reconcile all tenants in parallel using Java 25 StructuredTaskScope on Virtual Threads
            try (var scope = StructuredTaskScope.open(
                    StructuredTaskScope.Joiner.<TenantSettlementSummaryDto>allSuccessfulOrThrow(),
                    cf -> cf.withName("eod-settlement-reconciliation").withTimeout(Duration.ofSeconds(30)))) {

                var tasks = distinctTenants.stream()
                        .map(tenantId -> scope.fork(() -> reconcileSingleTenant(jdbcTemplate, settlementDate, tenantId)))
                        .toList();

                List<TenantSettlementSummaryDto> reports = scope.join()
                        .map(StructuredTaskScope.Subtask::get)
                        .toList();

                jdbcTemplate.batchUpdate(
                        """
                        MERGE INTO tenant_settlement_reports (
                            settlement_id, settlement_date, tenant_id, settled_count,
                            total_settled_volume, average_risk_score, discrepancy_count, generated_at
                        ) KEY (settlement_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        reports,
                        reports.size(),
                        (ps, report) -> {
                            ps.setString(1, report.settlementId());
                            ps.setString(2, report.settlementDate());
                            ps.setString(3, report.tenantId());
                            ps.setLong(4, report.settledCount());
                            ps.setBigDecimal(5, report.totalSettledVolume());
                            ps.setDouble(6, report.averageRiskScore());
                            ps.setLong(7, report.discrepancyCount());
                            ps.setTimestamp(8, Timestamp.from(report.generatedAt()));
                        }
                );

                // Invalidate cached analytics summaries so Query API reflects EOD reconciled state immediately
                for (TenantSettlementSummaryDto r : reports) {
                    nearCache.invalidateClusterWide("ariel:analytics:summary:" + r.tenantId());
                }
            }
            return RepeatStatus.FINISHED;
        };
    }

    private TenantSettlementSummaryDto reconcileSingleTenant(
            JdbcTemplate jdbcTemplate,
            String settlementDate,
            String tenantId
    ) {
        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*) AS cnt,
                       COALESCE(SUM(amount), 0) AS total_vol,
                       COALESCE(AVG(risk_score), 0.0) AS avg_risk,
                       SUM(CASE WHEN risk_score >= 0.55 THEN 1 ELSE 0 END) AS high_risk_cnt
                FROM ledger_entries
                WHERE tenant_id = ?
                """,
                (rs, _) -> new TenantSettlementSummaryDto(
                        settlementDate + ":" + tenantId,
                        settlementDate,
                        tenantId,
                        rs.getLong("cnt"),
                        rs.getBigDecimal("total_vol") == null ? BigDecimal.ZERO : rs.getBigDecimal("total_vol"),
                        rs.getDouble("avg_risk"),
                        rs.getLong("high_risk_cnt"),
                        Instant.now()
                ),
                tenantId
        );
    }

    @Bean
    public Step dailySettlementStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            Tasklet dailySettlementReconciliationTasklet
    ) {
        return new StepBuilder("dailySettlementStep", jobRepository)
                .tasklet(dailySettlementReconciliationTasklet, transactionManager)
                .build();
    }

    @Bean(name = DAILY_SETTLEMENT_JOB)
    public Job dailySettlementReconciliationJob(
            JobRepository jobRepository,
            @Qualifier("dailySettlementStep") Step dailySettlementStep
    ) {
        return new JobBuilder(DAILY_SETTLEMENT_JOB, jobRepository)
                .start(dailySettlementStep)
                .build();
    }

    // =========================================================================
    // JOB 3: COLD LAKEHOUSE OUTBOX ARCHIVAL & PRUNING JOB
    // =========================================================================

    @Bean
    @StepScope
    public Tasklet outboxHousekeepingTasklet(
            JdbcTemplate jdbcTemplate,
            @Value("#{jobParameters['cutoffEpochMillis'] ?: 0}") long cutoffEpochMillis,
            @Value("${ariel.batch.housekeeping.retention-days:7}") int retentionDays
    ) {
        return (contribution, _) -> {
            Instant cutoff = cutoffEpochMillis > 0
                    ? Instant.ofEpochMilli(cutoffEpochMillis)
                    : Instant.now().minus(Duration.ofDays(retentionDays));
            Timestamp cutoffTs = Timestamp.from(cutoff);
            Timestamp nowTs = Timestamp.from(Instant.now());

            // 1. Copy aged published outbox events into cold archive staging table
            int archived = jdbcTemplate.update(
                    """
                    MERGE INTO archived_outbox_events (
                        event_id, aggregate_type, aggregate_id, topic, payload_json,
                        correlation_id, tenant_id, created_at, published_at, archived_at
                    ) KEY (event_id)
                    SELECT event_id, aggregate_type, aggregate_id, topic, payload_json,
                           correlation_id, tenant_id, created_at, published_at, ?
                    FROM outbox_events
                    WHERE published = TRUE
                      AND published_at IS NOT NULL
                      AND published_at <= ?
                    """,
                    nowTs,
                    cutoffTs
            );

            // 2. Prune archived rows from active OLTP outbox_events table
            int deleted = jdbcTemplate.update(
                    """
                    DELETE FROM outbox_events
                    WHERE published = TRUE
                      AND published_at IS NOT NULL
                      AND published_at <= ?
                    """,
                    cutoffTs
            );

            for (int i = 0; i < archived; i++) {
                contribution.incrementReadCount();
            }
            contribution.incrementWriteCount(deleted);
            return RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step outboxHousekeepingStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            Tasklet outboxHousekeepingTasklet
    ) {
        return new StepBuilder("outboxHousekeepingStep", jobRepository)
                .tasklet(outboxHousekeepingTasklet, transactionManager)
                .build();
    }

    @Bean(name = OUTBOX_HOUSEKEEPING_JOB)
    public Job outboxHousekeepingJob(
            JobRepository jobRepository,
            @Qualifier("outboxHousekeepingStep") Step outboxHousekeepingStep
    ) {
        return new JobBuilder(OUTBOX_HOUSEKEEPING_JOB, jobRepository)
                .start(outboxHousekeepingStep)
                .build();
    }
}
