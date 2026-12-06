---
title: "22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 on Virtual Threads + O(1) Keyset Seek"
published: false
description: "Process 50k+ ledger items at 22,311 records/sec using Spring Batch 6.0.6, Java 25 Virtual Threads, O(1) Keyset Seek, and REQUIRES_NEW DLQs."
tags: java, springboot, database, performance
series: "23k RPS Fintech Engine on Java 25 & Spring Boot 4"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

Sub-15ms synchronous checkouts and sub-second Apache Kafka streams get all the conference applause—until `00:15 UTC` arrives and an enterprise merchant drops a **5,000,000-row partner payout file** or regulators demand an auditable **End-of-Day (EOD) multi-tenant settlement statement**.

If your batch engine still pages through PostgreSQL with `LIMIT 1000 OFFSET ?` on a fixed platform thread pool, throughput falls off a quadratic cliff long before sunrise. Worse, a single malformed row at record `999` can roll back an entire chunk—silently taking your dead-letter audit log down with it.

In [**Project Ariel**](https://github.com/linhtch90/ariel-system), we built [`services:ariel-batch-processor`](https://github.com/linhtch90/ariel-system/tree/main/services/ariel-batch-processor) on **Spring Batch 6.0.6**, **Spring Boot 4.1.2**, and **Java 25 LTS**. Here is what [`HighVolumeBatchProcessingBenchmarkTest`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighVolumeBatchProcessingBenchmarkTest.java) clocks on a single JVM node:

| Batch Pipeline Stage | Workload | Concurrency Mechanism | Measured Result |
| :--- | :--- | :--- | :--- |
| **1. Micro-Batch Staging** | `50,020` incoming records | Java 25 `Gatherers.windowFixed(2000)` + JDBC batch | Deterministic `0..7` hash buckets |
| **2. Partitioned Ingestion** | `50,000` valid + `20` poison pills | `8` Virtual Thread partitions + $O(1)$ Keyset Seek | **`2.24s` (`22,311 records/sec`)** |
| **3. Poison-Pill Quarantine** | `20` sanctioned/corrupt items | `.faultTolerant()` + `PROPAGATION_REQUIRES_NEW` | **`20/20` audited in `batch_dead_letters`** |
| **4. EOD Reconciliation** | `50,000` ledger entries (`5` tenants) | Java 25 `StructuredTaskScope.open(...)` | **`139ms` + L1/L2 cache invalidation** |

{% github linhtch90/ariel-system %}

![Project Ariel 3-Phase Data Flow: Fast Path, Streaming & Spring Batch 6](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png)

---

## 1. Spring Batch 6.0.6 on Spring Boot 4.1.2: What Changed?

Migrating from Spring Batch 5 to **Spring Batch 6.0.6** (`spring-boot-starter-batch-jdbc` in Spring Boot 4.1.2) comes with three cleanups that trip up muscle memory and unguided AI assistants alike:

1. **The `org.springframework.batch.infrastructure.*` Relocation**: Item readers, processors, writers, `ExecutionContext`, and `RepeatStatus` moved out of `batch.item` / `batch.repeat` into `org.springframework.batch.infrastructure.*`, while `JobParametersBuilder` lives in `org.springframework.batch.core.job.parameters.JobParametersBuilder` and `Partitioner` in `org.springframework.batch.core.partition.Partitioner`.
2. **Explicit Multi-Job Control**: Because `ariel-batch-processor` hosts three distinct `Job` beans (`bulkTransactionIngestionJob`, `dailySettlementReconciliationJob`, and `outboxHousekeepingJob`), we set `spring.batch.job.enabled=false` and launch jobs explicitly through `JobOperator.start(targetJob, jobParameters)`.
3. **Namespaced Flyway Schema Histories**: To keep `ariel-batch-processor` isolated on read replicas (`POSTGRES_READ_REPLICA_URL`, HikariCP `maximum-pool-size: 16`) and avoid `V1__*.sql` classpath collisions in multi-service tests, batch tables live under `classpath:db/batch-migration` tracked by `flyway_batch_schema_history`.

---

## 2. Why `OFFSET` Dies at Scale—And How Checkpointed $O(1)$ Keyset Seek Fixes It

Traditional offset pagination (`SELECT ... ORDER BY id LIMIT 1000 OFFSET 5000000`) forces PostgreSQL to walk the index, materialize `5,001,000` entries, and throw `5,000,000` of them in the trash on *every single chunk*. What starts at `1ms` on page 1 degrades into multi-second scans by page 5,000 ($O(N^2)$ total work).

Instead, [`V1__init_batch_domain_tables.sql`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/resources/db/batch-migration/V1__init_batch_domain_tables.sql) pairs an identity sequence (`item_seq`) with a composite B-Tree index tailored for seek predicates:

```sql
CREATE INDEX IF NOT EXISTS idx_staging_keyset_seek
    ON batch_staging_items (batch_id, partition_bucket, item_seq);
```

Our [`KeysetStagingItemReader.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) implements Spring Batch 6's `ItemStreamReader<StagedBatchRow>`, seeking directly past `lastSeenSeq` in $O(1)$ time and checkpointing progress into `ExecutionContext` on every chunk commit:

```java
package io.ariel.batch.job;

import io.ariel.batch.domain.StagedBatchRow;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStreamReader;

public class KeysetStagingItemReader implements ItemStreamReader<StagedBatchRow> {

    private static final String CHECKPOINT_LAST_SEQ_KEY = "ariel.keyset.lastSeenSeq";

    private static final String KEYSET_SEEK_SQL = """
            SELECT item_seq, batch_id, partition_bucket, item_id, tenant_id, account_id,
                   counterparty_id, amount, currency, region, risk_score, occurred_at
            FROM batch_staging_items
            WHERE batch_id = ?
              AND partition_bucket = ?
              AND item_seq > ?
            ORDER BY item_seq ASC
            FETCH FIRST ? ROWS ONLY
            """;

    private long lastSeenSeq = 0L;

    @Override
    public void open(ExecutionContext executionContext) {
        if (executionContext.containsKey(CHECKPOINT_LAST_SEQ_KEY)) {
            this.lastSeenSeq = executionContext.getLong(CHECKPOINT_LAST_SEQ_KEY);
        }
    }

    @Override
    public StagedBatchRow read() {
        if (pageBuffer.isEmpty() && !exhausted) {
            fetchNextKeysetPage(); // Binds (batchId, partitionBucket, lastSeenSeq, pageSize)
        }
        StagedBatchRow next = pageBuffer.poll();
        if (next != null) {
            this.lastSeenSeq = next.itemSeq();
        }
        return next;
    }

    @Override
    public void update(ExecutionContext executionContext) {
        executionContext.putLong(CHECKPOINT_LAST_SEQ_KEY, this.lastSeenSeq);
    }
}
```

Page `#5,000` executes the exact same index range scan (`<1ms`) as Page `#1`. Better yet, if Kubernetes evicts a spot pod at record `9,400,000` of a `10,000,000`-row settlement run, restarting the job reads `ariel.keyset.lastSeenSeq` from `BATCH_STEP_EXECUTION_CONTEXT` and resumes every partition from its exact last committed chunk.

---

## 3. Zero-Contention Virtual Thread Partitioning

Before launching a partitioned run, [`BatchJobOrchestrationService.stageBulkItems(...)`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/service/BatchJobOrchestrationService.java) slices incoming items with Java 25's `Stream.gather(Gatherers.windowFixed(2_000))` and assigns each item a deterministic bucket via `Math.floorMod(keySource.hashCode(), buckets)`.

Then [`BucketRangePartitioner.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BucketRangePartitioner.java) maps `0 .. gridSize - 1` into independent partition contexts, and [`ArielBatchJobsConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java) fans them out across **Java 25 Virtual Threads**:

```java
@Bean(name = "batchVirtualThreadExecutor")
public SimpleAsyncTaskExecutor batchVirtualThreadExecutor() {
    SimpleAsyncTaskExecutor executor = new SimpleAsyncTaskExecutor("ariel-batch-vt-");
    executor.setVirtualThreads(true);
    executor.setConcurrencyLimit(64);
    return executor;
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
            .<StagedBatchRow, LedgerEntryDto>chunk(defaultChunkSize)
            .transactionManager(transactionManager)
            .reader(keysetStagingItemReader)
            .processor(processor)
            .writer(bulkLedgerBatchWriter)
            .faultTolerant()
            .skip(CorruptBatchItemException.class)
            .skipLimit(skipLimit)
            .skipListener(skipListener)
            .retry(TransientDataAccessException.class)
            .retryLimit(3)
            .build();
}
```

Notice two subtle details here:
- **Explicit `.faultTolerant()`**: In Spring Batch 6's `StepBuilder`, you must transition to `FaultTolerantStepBuilder` via `.faultTolerant()` before wiring `.skip(...)` and `.retry(...)`.
- **Idempotent `MERGE INTO` Writes**: Because a retried or restarted chunk may replay rows prior to a failure point, `bulkLedgerBatchWriter` uses a `KEY (transaction_id)` upsert with `.assertUpdates(false)`—guaranteeing replay safety without duplicate-key crashes.

---

## 4. Isolating Poison Pills with `PROPAGATION_REQUIRES_NEW`

When [`BulkTransactionItemProcessor`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BulkTransactionItemProcessor.java) spots a negative amount, a `$5M+` cap breach, or `SANCTIONED_REGION`, it throws `CorruptBatchItemException`. Spring Batch skips the offending row and invokes [`BatchDeadLetterSkipListener.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java):

```java
public BatchDeadLetterSkipListener(
        JdbcTemplate jdbcTemplate,
        PlatformTransactionManager transactionManager,
        JsonMapper jsonMapper,
        ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider
) {
    this.jdbcTemplate = jdbcTemplate;
    this.requiresNewTx = new TransactionTemplate(transactionManager);
    this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    this.jsonMapper = jsonMapper;
    this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
}

private void recordDeadLetterRow(String jobName, String batchId, String itemId, String payload, Throwable cause) {
    final String truncatedReason = truncate(cause);
    requiresNewTx.executeWithoutResult(_ -> jdbcTemplate.update(
            INSERT_DLQ_SQL,
            UUID.randomUUID().toString(), jobName, batchId, itemId,
            payload, truncatedReason, Timestamp.from(Instant.now())
    ));
    if (kafkaTemplate != null) {
        kafkaTemplate.send(BATCH_DLQ_TOPIC, itemId, payload);
    }
}
```

> **Production War Story:** Early in our batch compliance testing, we noticed that whenever a write-side constraint failure forced Spring Batch to roll back a chunk transaction and enter single-item scan mode, `SkipListener` inserts executed on the ambient `JdbcTemplate` vanished! Why? Because without `PROPAGATION_REQUIRES_NEW`, the dead-letter `INSERT` enlisted in the *already poisoned* chunk transaction and rolled back right alongside the bad data—leaving ops with a nonzero `skipCount` in `BATCH_STEP_EXECUTION` and **zero rows** in `batch_dead_letters`. Wrapping the quarantine write in an independent `REQUIRES_NEW` transaction ensures every skipped payload survives rollbacks intact and emits an alert to `ariel.batch.dlq`.

---

## 5. `139ms` Parallel EOD Settlement with Java 25 `StructuredTaskScope`

Once bulk ingestion finishes, `dailySettlementReconciliationJob` reconciles daily volume, average risk score, and high-risk discrepancy counts per tenant. Rather than iterating over tenants sequentially, [`ArielBatchJobsConfig.dailySettlementReconciliationTasklet`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java#L166-L226) uses Java 25's **JEP 505 `StructuredTaskScope`** (plus unnamed lambda variables `(_, _)`):

```java
try (var scope = StructuredTaskScope.open(
        StructuredTaskScope.Joiner.<TenantSettlementSummaryDto>allSuccessfulOrThrow(),
        cf -> cf.withName("eod-settlement-reconciliation").withTimeout(Duration.ofSeconds(30)))) {

    distinctTenants.forEach(tenantId ->
            scope.fork(() -> reconcileSingleTenant(jdbcTemplate, settlementDate, tenantId)));

    List<TenantSettlementSummaryDto> reports = scope.join()
            .map(StructuredTaskScope.Subtask::get)
            .toList();

    jdbcTemplate.batchUpdate(UPSERT_SETTLEMENT_SQL, reports, reports.size(), /* ... */);

    for (TenantSettlementSummaryDto r : reports) {
        nearCache.invalidateClusterWide("ariel:analytics:summary:" + r.tenantId());
    }
}
```

Reconciling `50,000` ledger entries across `5` tenants completes in **`139ms`**, batch-upserts `tenant_settlement_reports`, and broadcasts cluster-wide cache invalidations over Redis Pub/Sub so `ariel-query-service` serves fresh EOD numbers on the very next read.

---

## Run It Yourself

Clone the repository and run both the `ariel-batch-processor` integration suite and the `50,000`-record 8-partition Virtual Thread benchmark locally (no Docker daemon required):

```bash
# 1. Run keyset reader unit tests & MockMvc + Spring Batch 6 integration tests:
./gradlew :services:ariel-batch-processor:test

# 2. Execute the 50,000-record + 20-poison-pill 8-partition benchmark:
./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "*HighVolumeBatchProcessingBenchmarkTest" --rerun-tasks
```

---

## Series Navigation & Companion Reading

- **🗺️ Master Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **⬅️ Previous (Series 3, Part 3)**: [`part-03-zero-dual-writes-outbox-and-stream-gatherers.md`](./part-03-zero-dual-writes-outbox-and-stream-gatherers.md) — *Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()`*
- **➡️ Next (Series 3, Part 5)**: [`part-05-chaos-engineering-flash-sales-and-resilience4j.md`](./part-05-chaos-engineering-flash-sales-and-resilience4j.md) — *Surviving a 100x Flash Sale & Total Redis Blackout with Java 25 & Resilience4j*
- **🔗 Companion Deep-Dives**:
  - **Series 1, Part 3**: [`part-03-durable-spine-postgres-batch-and-kafka.md`](../series-1-anatomy-of-the-stack/part-03-durable-spine-postgres-batch-and-kafka.md)
  - **Series 2, Part 3**: [`part-03-practical-cqrs-and-polyglot-persistence.md`](../series-2-cloud-native-blueprint/part-03-practical-cqrs-and-polyglot-persistence.md)
