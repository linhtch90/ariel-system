# 07 — High-Performance Batch Processing Guide (`ariel-batch-processor`)

While **Project Ariel** uses **synchronous Virtual Threads (`<15ms` P99)** for live checkouts and **Apache Kafka Streaming (`ariel-stream-processor`)** for real-time sub-second projections, enterprise financial platforms also require **High-Performance Batch Processing** for scheduled settlements, multi-million-row partner file imports, and cold lakehouse archival.

This guide explains how **`services:ariel-batch-processor` (Port `8086`)** implements ultra-fast, fault-tolerant, restartable batch jobs using **Spring Batch 6.0**, **Spring Boot 4.1.2**, and **Java 25**.

---

## 1. Streaming vs. Batch in Project Ariel: When Do We Use Each?

| Workload Type | Engine in Project Ariel | Why? |
| :--- | :--- | :--- |
| **Live Fraud Velocity & Real-Time Dashboards** | **Data Streaming** (`ariel-stream-processor` + Kafka) | Must react within `<100ms` of an event occurring to block stolen-card attacks and update live merchant KPIs. |
| **Bulk Partner Payout / Chargeback Files (1M+ rows)** | **Batch Processing** (`ariel-batch-processor` — `bulkTransactionIngestionJob`) | Arrives as a bounded bulk dataset; requires partitioned parallel throughput, chunked checkpoints, and per-row dead-letter skip reports. |
| **End-of-Day (EOD) Tenant Financial Settlement** | **Batch Processing** (`ariel-batch-processor` — `dailySettlementReconciliationJob`) | Runs at a deterministic accounting cutoff (`00:15 UTC` daily) across complete daily ledgers to produce auditable settlement statements. |
| **Aged Outbox Archival & OLTP Table Pruning** | **Batch Processing** (`ariel-batch-processor` — `outboxHousekeepingJob`) | Periodically moves aged `published = true` outbox rows to cold archive storage and prunes active PostgreSQL indexes. |

---

## 2. Five High-Performance Engineering Techniques Inside `ariel-batch-processor`

### 2.1 Multi-Partition Parallelism on Java 25 Virtual Threads
- **Where in code**: [`BucketRangePartitioner.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BucketRangePartitioner.java) & [`ArielBatchJobsConfig.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java)
- **How it works**:
  1. `BatchJobOrchestrationService.stageBulkItems(...)` uses **Java 25 `Stream.gather(Gatherers.windowFixed(2000))`** to bulk-insert incoming items into `batch_staging_items`, assigning each item a deterministic `partition_bucket` (`0 .. N-1`).
  2. `BucketRangePartitioner` splits the job into `N` independent partitions (default `8`, configurable up to `64`).
  3. `TaskExecutorPartitionHandler` executes all partition worker steps concurrently on **`SimpleAsyncTaskExecutor` with `setVirtualThreads(true)`**—achieving **~18,750+ records/sec** on a single node with zero lock contention between partitions.

### 2.2 $O(1)$ Keyset (Seek) Pagination Instead of `OFFSET`
- **Where in code**: [`KeysetStagingItemReader.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java)
- **Why `OFFSET` fails at scale**: Traditional SQL paging (`LIMIT 1000 OFFSET 5000000`) forces PostgreSQL to scan and discard `5,000,000` rows on every page ($O(N^2)$ degradation).
- **How Ariel solves it**: `KeysetStagingItemReader` queries `WHERE batch_id = ? AND partition_bucket = ? AND item_seq > ? ORDER BY item_seq ASC FETCH FIRST ? ROWS ONLY` backed by composite index `idx_staging_keyset_seek`. Page #5,000 is just as fast (`<1ms`) as Page #1.

### 2.3 Checkpointed Restartability (`ExecutionContext`)
- **Where in code**: `KeysetStagingItemReader.open(ExecutionContext)` & `update(ExecutionContext)`
- **How it works**: At the end of every committed chunk (`1,000` items), Spring Batch persists `ariel.keyset.lastSeenSeq` into the PostgreSQL `BATCH_STEP_EXECUTION_CONTEXT` table. If a pod is evicted at record `9,400,000` of a `10,000,000`-row run, restarting the job resumes each partition from its exact `lastSeenSeq` checkpoint!

### 2.4 Fault-Tolerant Chunks & `REQUIRES_NEW` Poison-Pill Quarantine
- **Where in code**: [`BulkTransactionItemProcessor.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BulkTransactionItemProcessor.java) & [`BatchDeadLetterSkipListener.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java)
- **How it works**:
  - `bulkIngestionWorkerStep` enables Spring Batch 6 `.faultTolerant().skip(CorruptBatchItemException.class).skipLimit(...)`.
  - When a corrupted or sanctioned item is encountered, Spring Batch isolates the bad item and invokes `BatchDeadLetterSkipListener`, which writes the offending payload + error reason into `batch_dead_letters` inside an isolated **`PROPAGATION_REQUIRES_NEW`** transaction (so the audit record is never lost when the chunk rolls back) and publishes to `ariel.batch.dlq`.

### 2.5 Zero Impact on the `<15ms` Live Fast Path
- **Where in code**: [`application.yml`](../../services/ariel-batch-processor/src/main/resources/application.yml) & [`ariel-batch-cronjob-and-keda.yaml`](../../deploy/k8s/ariel-batch-cronjob-and-keda.yaml)
- **How it works**: `ariel-batch-processor` runs in its own isolated deployment (`Port 8086`) with a bounded HikariCP pool (`maximum-pool-size: 16`) pointed at `POSTGRES_READ_REPLICA_URL` and uses a dedicated Flyway history table (`flyway_batch_schema_history` under `classpath:db/batch-migration`).

---

## 3. Triggering & Monitoring Batch Jobs via REST API

You can launch and monitor batch jobs directly on `ariel-batch-processor` (`http://localhost:8086`) or through `ariel-edge-gateway` (`http://localhost:8080`):

### A. Launch Bulk Transaction Ingestion Job
```bash
curl -i -X POST http://localhost:8080/api/v1/batch/jobs/launch \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: tenant-acme" \
  -d '{
    "jobName": "bulkTransactionIngestionJob",
    "settlementDate": "2026-12-06",
    "partitionCount": 8,
    "chunkSize": 1000,
    "parameters": { "batchId": "partner-payout-20261206-01" },
    "inlineItems": [
      {
        "itemId": "payout-001",
        "tenantId": "tenant-acme",
        "accountId": "acc-101",
        "counterpartyId": "vendor-88",
        "amount": 1250.00,
        "currency": "USD",
        "region": "US-EAST",
        "riskScore": 0.02
      }
    ]
  }'
```

### B. Launch End-of-Day (EOD) Tenant Settlement Reconciliation
```bash
curl -s -X POST http://localhost:8080/api/v1/batch/jobs/launch \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: tenant-acme" \
  -d '{
    "jobName": "dailySettlementReconciliationJob",
    "settlementDate": "2026-12-06",
    "partitionCount": 8,
    "chunkSize": 1000
  }' | jq .
```

### C. Query Reconciled Settlement Reports & Job Execution Status
```bash
# Inspect job execution metrics (recordsRead, recordsWritten, recordsSkipped, durationMillis):
curl -s http://localhost:8086/api/v1/batch/executions/1 | jq .

# Retrieve EOD settlement summaries for a date:
curl -s http://localhost:8086/api/v1/batch/settlements/2026-12-06 | jq .
```

---

## 4. Running the Batch Tests & 50,000-Record Benchmark

```bash
# Run unit & MockMvc/SpringBatch integration tests in ariel-batch-processor:
./gradlew :services:ariel-batch-processor:test

# Run the 50,000-record 8-partition Virtual Thread batch benchmark:
./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*HighVolumeBatchProcessingBenchmarkTest" --rerun-tasks
```

---

*[← 06 — Complete Testing, Load & Chaos Guide](06-performance-load-and-chaos-testing.md) • [README Home](../../README.md) • [Architecture Deep-Dive →](../architecture/architecture-deep-dive.md)*
