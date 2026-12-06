---
title: "Practical CQRS & Polyglot Persistence: Separating OLTP Ledgers, OLAP Analytics, Streaming & Cutoff Batch"
published: false
description: "Decouple <15ms ACID checkouts from billion-row analytics with practical CQRS, polyglot storage, micro-batches, and 00:15 UTC batch."
tags: systemdesign, database, microservices, architecture
series: "Beyond CRUD Microservices: Cloud-Native Blueprint"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

PostgreSQL is an extraordinary database—until you ask a single row-oriented primary instance to lock account balances in `<5ms`, ingest 50,000 raw device telemetry events per second, compute live `quantile(0.99)` risk aggregations over 400 million rows, and execute a 10-million-row End-of-Day (EOD) settlement scan at the same time.

No single storage engine can bend the laws of disk layout and B-tree physics to excel at all four access patterns simultaneously. Yet many teams swing to the opposite extreme, adopting heavyweight Event Sourcing frameworks where reconstructing an account balance requires replaying 14,000 domain events. What production systems actually need is **Practical CQRS (Command Query Responsibility Segregation)** paired with purposeful **Polyglot Persistence** and a **Hybrid Streaming + Micro-Batch + Cutoff Batch** topology.

In Part 3 of *Beyond CRUD Microservices*, we walk through how [**Project Ariel**](https://github.com/linhtch90/ariel-system) isolates its `<15ms P99` financial write plane from sub-second merchant dashboards, linear-scale telemetry, and `22,300+ records/sec` daily settlement cutoffs.

{% github linhtch90/ariel-system %}

---

## 1. Practical CQRS Without Event-Sourcing Dogma

CQRS is often overcomplicated in conference talks. At its core, Practical CQRS enforces a single operational invariant (**Invariant 4** in [Ariel's Business Domain Guide](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/02-business-domain-and-scenarios.md)): **read queries must never contend for locks, buffer cache, or IOPS on the live transactional ledger**.

```text
                        SYNCHRONOUS OLTP WRITE PLANE (<15ms P99)
  Client ──► Edge (:8080) ──► Ingestion (:8081) ──► Risk (:8082) ──► Ledger (:8083)
                                                                          │
                                                    Single ACID TX        ▼
                                               [account_balances + ledger_entries
                                                      + outbox_events] (PostgreSQL 17)
                                                                          │
                        ASYNCHRONOUS DURABLE EVENT BRIDGE                 │ FOR UPDATE SKIP LOCKED
                                                                          ▼
                                                             Apache Kafka KRaft (acks=all)
                                                                          │
                        IN-STREAM MICRO-BATCH FAN-OUT (windowFixed(100))  ▼
                                                             Stream Processor (:8084)
                                                            ┌─────────────┼─────────────┐
                                                            ▼             ▼             ▼
                                                       ClickHouse     ScyllaDB     Redis Pub/Sub
                                                      (MergeTree)  (UNLOGGED CQL) (L1 Invalidate)
                                                            └──────┬──────┘             │
                        NEAR-CACHED CQRS READ PLANE                ▼                    ▼
  CFO Dashboard ──► Edge (:8080) ──► Query API (:8085) ◄── TwoTierNearCache (Caffeine L1 + Redis L2)
```

Notice what we **did not** do:
- `ariel-ledger-service` (`:8083`) still stores concrete, queryable relational tables (`account_balances` with `@Version` optimistic locking and immutable `ledger_entries`). Auditors can inspect exact balances at any moment.
- `ariel-query-service` (`:8085`) owns zero foreign keys into PostgreSQL. Inside [`AnalyticsQueryService`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/service/AnalyticsQueryService.java), `GET /api/v1/analytics/tenants/{tenantId}/summary` reads from **ClickHouse** and **ScyllaDB** behind a single-flight `TwoTierNearCache` (`L1 Caffeine + L2 Redis`) so 1,000 concurrent CFO dashboard refreshes coalesce into one OLAP query and serve subsequent hits from pod RAM in **`<100µs`**:

```java
public AnalyticsSummaryDto getTenantSummary(String tenantId) {
    String cacheKey = "ariel:analytics:summary:" + tenantId;
    String cachedJson = nearCache.getOrLoad(cacheKey, _ -> {
        if (clickHouseClient != null) {
            AnalyticsSummaryDto live = clickHouseClient.queryTenantSummary(tenantId);
            return jsonMapper.writeValueAsString(live);
        }
        return jsonMapper.writeValueAsString(fallbackProjection(tenantId));
    });
    return jsonMapper.readValue(cachedJson, AnalyticsSummaryDto.class);
}
```

---

## 2. The Polyglot Persistence Decision Matrix

Adding a database carries operational cost, so every store in [ADR-007](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/05-system-design-architecture-and-adrs.md) had to justify its existence by solving an access pattern where PostgreSQL or Redis alone would bottleneck:

![Project Ariel Scaling & Polyglot Topology](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png)

| Storage Engine | Physical Data Layout | Role in Project Ariel | Why Not Just Use PostgreSQL? |
| :--- | :--- | :--- | :--- |
| **Caffeine (L1) + Redis 8 (L2)** | In-heap hash map + networked RAM + Pub/Sub | Hot tenant rules (`<100µs`), Lua rate limits, 24h idempotency locks, near-cache projections | Eliminates `90%+` of network hops and shields disk-backed stores during `100k RPS` flash sales. |
| **PostgreSQL 17** | Row-oriented heap + B-tree indexes + WAL | ACID `account_balances` (`@Version`), `ledger_entries`, `outbox_events`, Spring Batch checkpoints | **PostgreSQL wins here**: strict serializable/optimistic balance integrity and zero-dual-write ACID commits. |
| **ClickHouse** | Columnar `MergeTree` + SIMD vectorized scans | Real-time merchant KPIs (`SUM(amount)`, `AVG(risk)`, `quantile(0.99)`) via [`ClickHouseOlapQueryClient`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/adapter/ClickHouseOlapQueryClient.java) | Scanning 2 numeric columns across 500M rows takes `<40ms` in columnar storage vs. multi-second full-row I/O in B-trees. |
| **ScyllaDB / Cassandra** | Masterless partitioned LSM-tree wide-column ring | High-velocity audit & device telemetry keyed by `(tenant_id, bucket_day)` via [`ScyllaCqlTelemetrySinkClient`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java) | Append-only LSM memtables absorb millions of time-series writes/sec linearly without B-tree page-split contention. |
| **Apache Iceberg (S3/MinIO)** | Immutable columnar Parquet + snapshot metadata | Multi-year regulatory retention, historical backfills & ML fraud model training | Object storage costs pennies per GB/month vs. expensive NVMe block storage on live clusters. |

---

## 3. Why Streaming Alone Fails Analytical Databases (And How Micro-Batching Fixes It)

> **Production War Story:** A telemetry team I worked with connected 32 Kafka consumer threads directly to ClickHouse, executing one `INSERT` HTTP call per Kafka message at 18,000 events/sec. Within twenty minutes, ClickHouse threw `Too many parts (300)` and halted ingestion—because every single-row insert created a separate immutable storage part on disk that background `MergeTree` compaction threads couldn't merge fast enough. Columnar and wide-column databases hate row-by-row chatter; they crave **micro-batches**.

In [`ValidatedTransactionStreamProcessor`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java) (`:8084`), Ariel bridges continuous Kafka streaming with storage-friendly micro-batching in under 30 lines of code:

1. **Poison-Pill Quarantine First**: Corrupt JSON payloads are routed immediately to `ariel.dlq` so one malformed event never blocks valid records.
2. **In-Stream Micro-Windowing (`Gatherers.windowFixed(100)`)**: Java 25 Stream Gatherers slice variable-sized Kafka poll batches into crisp 100-event micro-windows—delivering **sub-200ms end-to-end freshness** with **100x fewer storage round-trips**.
3. **Parallel Polyglot Sink Fan-Out**: Each 100-event window fans out concurrently across Virtual Threads to ScyllaDB (`UNLOGGED BATCH` CQL grouped by `(tenant_id, bucket_day)`), ClickHouse (`JSONEachRow` NDJSON bulk append), and cluster-wide Redis Pub/Sub L1 cache invalidation:

```java
List<List<ValidatedTransactionEvent>> microBatches = validEvents.stream()
        .gather(Gatherers.windowFixed(microBatchWindowSize))
        .toList();

for (List<ValidatedTransactionEvent> microBatch : microBatches) {
    try (var scope = StructuredTaskScope.open(
            StructuredTaskScope.Joiner.<Integer>awaitAllSuccessfulOrThrow(),
            cf -> cf.withName("polyglot-sink-fanout").withTimeout(Duration.ofSeconds(5)))) {

        scope.fork(() -> polyglotSink.writeScyllaTimeSeriesBatch(microBatch));
        scope.fork(() -> polyglotSink.writeClickHouseOlapBatch(microBatch));
        scope.fork(() -> polyglotSink.updateRedisAndInvalidateProjections(microBatch));

        scope.join();
    }
}
```

As soon as `updateRedisAndInvalidateProjections` publishes `ariel:analytics:summary:<tenantId>` on Redis channel `ariel:cache:invalidation`, every `ariel-query-service` pod evicts its stale L1 Caffeine entry in `<1ms`:

```java
public int updateRedisAndInvalidateProjections(List<ValidatedTransactionEvent> microBatch) {
    microBatch.stream()
            .map(ValidatedTransactionEvent::tenantId)
            .distinct()
            .forEach(tenantId -> nearCache.invalidateClusterWide("ariel:analytics:summary:" + tenantId));
    return microBatch.size();
}
```

Deduplicating by `tenantId` per 100-event window prevents invalidation storms when a single merchant processes 50 transactions in the same millisecond, keeping CQRS read projections coherent within `~150–200ms` of ledger commit.

---

## 4. Why Event Streaming Doesn't Replace Scheduled Cutoff Batch (`:8086`)

A popular myth in modern data engineering is that *"everything is a stream; batch is legacy."* Try telling that to a CFO or financial regulator. Banks settle partner payouts against **deterministic accounting cutoffs** (`00:15 UTC`), ingest bounded 2-million-row chargeback CSVs/JSONs from card networks, and prune aged outbox tables on off-peak schedules.

Rather than running `LIMIT 1000 OFFSET 5000000` loops inside live API pods (which degrade to $O(N^2)$ full-table scans on deep pages), Ariel isolates bulk and cutoff workloads in **`ariel-batch-processor` (`:8086`)** ([High-Performance Batch Guide](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/07-high-performance-batch-processing.md)):

| Architectural Tier | Latency / Cadence | Engine in Project Ariel | Ideal Workload |
| :--- | :--- | :--- | :--- |
| **1. Continuous Stream** | `<50ms` event propagation | Outbox (`SKIP LOCKED`) $\rightarrow$ Kafka KRaft | Live fraud velocity & downstream domain triggers |
| **2. In-Stream Micro-Batch** | `<200ms` (`100`-event windows) | `ariel-stream-processor` (`Gatherers.windowFixed`) | ClickHouse `MergeTree` & ScyllaDB `UNLOGGED BATCH` sinks |
| **3. Operational Cutoff Batch** | Scheduled `00:15 UTC` / On-Demand | `ariel-batch-processor` (Spring Batch 6 + Virtual Threads) | `1M+` partner payout files, EOD settlement & Outbox pruning |
| **4. Cold Lakehouse** | Hourly / Daily Parquet snapshots | Apache Iceberg on S3 / MinIO | 7-year compliance retention & offline ML feature training |

Inside [`ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml), a Kubernetes `CronJob` triggers `dailySettlementReconciliationJob` at `00:15 UTC` (`concurrencyPolicy: Forbid`) against `POSTGRES_READ_REPLICA_URL` with a capped HikariCP pool (`maximum-pool-size: 16`) and a dedicated Flyway history table (`flyway_batch_schema_history`):

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: ariel-eod-settlement-reconciliation
  namespace: ariel-prod
spec:
  schedule: "15 0 * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      template:
        spec:
          restartPolicy: OnFailure
          containers:
            - name: trigger-eod-settlement
              image: curlimages/curl:8.10.1
              args:
                - "-sSf"
                - "-X"
                - "POST"
                - "http://ariel-batch-processor.ariel-prod.svc.cluster.local:8086/api/v1/batch/jobs/launch"
                - "-H"
                - "Content-Type: application/json"
                - "-d"
                - '{"jobName":"dailySettlementReconciliationJob","partitionCount":8,"chunkSize":1000}'
```

Meanwhile, [`KeysetStagingItemReader`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) replaces $O(N^2)$ `OFFSET` scans with **$O(1)$ Keyset Seek pagination** across 8 parallel Virtual Thread partitions (`BucketRangePartitioner`), persisting `ariel.keyset.lastSeenSeq` in Spring Batch's `ExecutionContext`:

```java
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

@Override
public void open(ExecutionContext executionContext) {
    if (executionContext.containsKey("ariel.keyset.lastSeenSeq")) {
        this.lastSeenSeq = executionContext.getLong("ariel.keyset.lastSeenSeq");
    }
}

@Override
public void update(ExecutionContext executionContext) {
    executionContext.putLong("ariel.keyset.lastSeenSeq", this.lastSeenSeq);
}
```

Because `lastSeenSeq` is checkpointed into `BATCH_STEP_EXECUTION_CONTEXT` after every 1,000-row chunk—and corrupt items are quarantined to `batch_dead_letters` + `ariel.batch.dlq` via [`BatchDeadLetterSkipListener`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java) (`PROPAGATION_REQUIRES_NEW`)—page #10,000 executes in the same `<1ms` index seek as page #1, sustaining **22,300+ records/sec** with exact-cursor restartability if a pod is evicted mid-run.

---

## Verify It Yourself

Run the stream micro-batcher, near-cached CQRS query service, and 50,000-record 8-partition Virtual Thread batch benchmark right from your terminal:

```bash
# 1. Verify Stream Gatherer micro-batching, parallel polyglot sinks & poison-pill DLQ isolation:
./gradlew :services:ariel-stream-processor:test :services:ariel-query-service:test

# 2. Run the 50,000-record 8-partition Keyset Seek & EOD Settlement benchmark (~22,300+ records/sec):
./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*HighVolumeBatchProcessingBenchmarkTest" --rerun-tasks
```

---

## Series Navigation & Companion Reading

- **Previous**: [Part 2 — Engineering a `<15ms P99` Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts](./part-02-latency-budgets-gateways-and-error-contracts.md)
- **Current**: **Part 3 — Practical CQRS & Polyglot Persistence: Separating OLTP Ledgers, OLAP Analytics, Streaming & Cutoff Batch**
- **Next**: [Part 4 — Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Transactional Outbox & DLQs](./part-04-distributed-reliability-without-2pc.md)
- **Upcoming in Series 2**:
  - [Part 5 — The 5-Layer Zero-Docker Testing Pyramid](./part-05-five-layer-zero-docker-testing-pyramid.md)
  - [Part 6 — Day-2 Kubernetes Engineering, AppCDS & HPA vs. KEDA](./part-06-day2-kubernetes-appcds-and-autoscaling.md)
- **Companion Deep-Dives Across Sister Series**:
  - [Series 1, Part 4 — ClickHouse *and* ScyllaDB Together: Columnar OLAP + Wide-Column Telemetry Behind Kafka](../series-1-anatomy-of-the-stack/part-04-analytical-power-duo-clickhouse-and-scylladb.md)
  - [Series 3, Part 4 — 22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 on Virtual Threads + $O(1)$ Keyset Seek](../series-3-java25-and-springboot4/part-04-spring-batch-6-virtual-threads-keyset-seek.md)
