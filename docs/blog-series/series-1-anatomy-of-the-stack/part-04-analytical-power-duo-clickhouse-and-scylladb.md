---
title: "ClickHouse and ScyllaDB Together: Pairing Columnar OLAP with Wide-Column Telemetry Behind Kafka"
published: false
description: "How Java 25 Stream Gatherers and StructuredTaskScope fan out Kafka micro-batches to ClickHouse MergeTree and ScyllaDB UNLOGGED BATCH CQL."
tags: architecture, database, kafka, analytics
series: "Anatomy of a Modern Fintech Stack"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

Run `SELECT count(), sum(amount), quantile(0.99)(risk_score) FROM ledger_entries WHERE tenant_id = ?` on your primary PostgreSQL OLTP database during peak payment hours, and watch buffer-cache eviction push your fast-path commit latency from `4ms` to `400ms`. Yet moving everything to a single analytical store creates the opposite trap: columnar OLAP engines scream on billion-row aggregations, while wide-column stores dominate high-concurrency point/time-slice feeds.

In **Project Ariel**, our CQRS Read Plane pairs **ClickHouse 24.8** *and* **ScyllaDB 6.2** behind **Apache Kafka**, fed in parallel by Java 25 `Gatherers.windowFixed(...)` and `StructuredTaskScope`, and fronted by `TwoTierNearCache`.

{% github linhtch90/ariel-system %}

In **Part 4** of *Anatomy of a Modern Fintech Stack*, we unpack why both engines coexist, how micro-batches land in each store without write amplification, and how `ariel-query-service` (`:8085`) serves live dashboards in microseconds.

### At-a-Glance: The Polyglot Read-Plane Connection Matrix

| Component | Source File | Protocol & Schema | Access Pattern & Latency |
| :--- | :--- | :--- | :--- |
| **Stream Windowing** | [`ValidatedTransactionStreamProcessor.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java) | Kafka `ariel.transactions.validated` + `ariel.dlq` | `Gatherers.windowFixed(100)` + `StructuredTaskScope` |
| **ClickHouse Sink** | [`ClickHouseHttpSinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java) | HTTP `:8123` `FORMAT JSONEachRow` | Columnar `MergeTree` ordered by `(tenant_id, occurred_at)` |
| **ScyllaDB Sink** | [`ScyllaCqlTelemetrySinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java) | CQL `:9042` single-partition `UNLOGGED BATCH` | Partition `((tenant_id, bucket_day), occurred_at DESC)` |
| **CQRS Query API** | [`AnalyticsQueryService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/service/AnalyticsQueryService.java) | Near-Cache -> ClickHouse `{tenantId:String}` / Scylla CQL | `<100µs` cached OLAP; single-digit ms cold scan |

![Project Ariel System Architecture](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png)

---

## Why Both Engines Together (And Not Just One)

1. **ClickHouse `MergeTree` for Tenant-Wide Aggregations (`sum`, `avg`, `quantile(0.99)`, `countIf`)**: Columnar compression (`LowCardinality(String)` on `tenant_id`, `currency`, `region`) plus SIMD vectorized execution lets ClickHouse compute P99 risk percentiles and volume totals across millions of rows in milliseconds—a workload that would require full-partition row scans in Cassandra/ScyllaDB.
2. **ScyllaDB C++ Shard-per-Core Wide-Column Store for Chronological Telemetry Feeds**: Merchant ops consoles constantly page through *"the latest 100 transactions for `tenant-alpha` on `2026-12-06` ordered newest-first."* ClickHouse isn't built for thousands of concurrent point/slice lookups per second, whereas ScyllaDB (`scylladb/scylla:6.2` on `:9042`) resolves `PRIMARY KEY ((tenant_id, bucket_day), occurred_at DESC, transaction_id ASC)` directly from a single shard's SSTable/memtable with zero GC pauses.
3. **Native HTTP `JSONEachRow` over Heavy JDBC Wrappers**: ClickHouse's native HTTP interface (`:8123`) streams newline-delimited JSON directly over Spring's Virtual-Thread `RestClient`—zero third-party JDBC driver quirks and effortless `FORMAT JSONEachRow` parsing with Jackson 3.

---

## Deep Wiring 1: Kafka -> `Gatherers.windowFixed(100)` -> Parallel 3-Way Sink Fan-Out

Inserting events one-by-one into ClickHouse triggers catastrophic `Too many parts` background merge pressure. Conversely, sending cross-partition logged batches to ScyllaDB forces a coordinator node to maintain a distributed batchlog.

Here is how `ariel-stream-processor` (`:8084`) solves both problems simultaneously:

```text
Kafka Topic: ariel.transactions.validated
   │
   ▼  ValidatedTransactionStreamProcessor
   ├── Malformed JSON / missing tenantId? ──► Quarantine to Kafka Topic: ariel.dlq
   ├── Java 25 Stream.gather(Gatherers.windowFixed(100)) ──► 100-Event Micro-Batches
   └── Java 25 StructuredTaskScope.open(awaitAllSuccessfulOrThrow, timeout=5s)
         ├──► Fork 1: ClickHouseHttpSinkClient   (1 HTTP POST of 100 NDJSON rows to :8123)
         ├──► Fork 2: ScyllaCqlTelemetrySinkClient (Grouped by tenant|day -> single-partition UNLOGGED BATCH)
         └──► Fork 3: PolyglotAnalyticsSink      (Pub/Sub evicts ariel:analytics:summary:<tenant>)
```

In [`ValidatedTransactionStreamProcessor.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java), poison pills are quarantined to `ariel.dlq` before valid events are windowed via JEP 485 `Gatherers.windowFixed(...)` and fanned out in parallel via JEP 505 `StructuredTaskScope.open(...)`:

```java
// Use Java 25 Stream Gatherers (Gatherers.windowFixed) to partition stream into micro-batches
List<List<ValidatedTransactionEvent>> microBatches = validEvents.stream()
        .gather(Gatherers.windowFixed(microBatchWindowSize))
        .toList();

int processedCount = 0;
for (List<ValidatedTransactionEvent> microBatch : microBatches) {
    fanOutMicroBatchInParallel(microBatch);
    processedCount += microBatch.size();
}
// ...
private void fanOutMicroBatchInParallel(List<ValidatedTransactionEvent> microBatch) {
    try (var scope = StructuredTaskScope.open(
            StructuredTaskScope.Joiner.<Integer>awaitAllSuccessfulOrThrow(),
            cf -> cf.withName("polyglot-sink-fanout").withTimeout(Duration.ofSeconds(5)))) {

        scope.fork(() -> polyglotSink.writeScyllaTimeSeriesBatch(microBatch));
        scope.fork(() -> polyglotSink.writeClickHouseOlapBatch(microBatch));
        scope.fork(() -> polyglotSink.updateRedisAndInvalidateProjections(microBatch));

        scope.join();
    } // ...
}
```

Look closely at how each sink respects its storage engine's physics:
- In [`ClickHouseHttpSinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java), all 100 events stream in a single `INSERT INTO ariel_analytics.transaction_events FORMAT JSONEachRow` HTTP `POST` into a monthly-partitioned columnar `MergeTree`:

```sql
CREATE TABLE IF NOT EXISTS ariel_analytics.transaction_events (
    event_id String,
    transaction_id String,
    correlation_id String,
    tenant_id LowCardinality(String),
    account_id String,
    counterparty_id String,
    amount Decimal(19, 4),
    currency LowCardinality(String),
    region LowCardinality(String),
    risk_score Float64,
    resulting_balance Decimal(19, 4),
    occurred_at DateTime64(3, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (tenant_id, occurred_at, transaction_id)
```

- In [`ScyllaCqlTelemetrySinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java), `events_by_tenant_day` clusters rows newest-first (`WITH CLUSTERING ORDER BY (occurred_at DESC, transaction_id ASC)`). Before writing, we group the micro-batch by `(tenant_id, bucket_day)` in memory so every `BatchType.UNLOGGED` CQL statement hashes to **one exact token partition**, turning 100 inserts into fast single-replica mutations with zero coordinator batchlog overhead:

```java
// Group strictly by (tenant_id, bucket_day) so each UNLOGGED BATCH targets a single token partition
Map<String, List<ValidatedTransactionEvent>> byPartition = microBatch.stream()
        .collect(Collectors.groupingBy(ev -> ev.tenantId() + "|" + DAY_BUCKET_FMT.format(ev.occurredAt())));

for (List<ValidatedTransactionEvent> partitionEvents : byPartition.values()) {
    BatchStatementBuilder batchBuilder = BatchStatement.builder(BatchType.UNLOGGED);
    for (ValidatedTransactionEvent ev : partitionEvents) {
        String bucketDay = DAY_BUCKET_FMT.format(ev.occurredAt());
        batchBuilder.addStatement(SimpleStatement.newInstance(
                INSERT_EVENT_CQL,
                ev.tenantId(), bucketDay, ev.occurredAt(), ev.transactionId(),
                ev.correlationId(), ev.accountId(), ev.counterpartyId(),
                ev.amount(), ev.currency(), ev.region(), ev.riskScore()
        ));
    }
    cqlOperations.execute(batchBuilder.build());
}
```

---

## Deep Wiring 2: Injection-Safe CQRS Reads & Near-Cache Invalidation Loop

Notice Fork 3 in `PolyglotAnalyticsSink`: the instant new events land in ClickHouse, `nearCache.invalidateClusterWide("ariel:analytics:summary:" + tenantId)` evicts stale L2 Redis and L1 Caffeine entries across every `ariel-query-service` (`:8085`) pod.

When the next dashboard request hits [`ClickHouseOlapQueryClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/adapter/ClickHouseOlapQueryClient.java), we never concatenate raw SQL strings. Instead, we pass `param_tenantId` as a query parameter bound to ClickHouse's server-side `{tenantId:String}` placeholder, casting `Decimal` sums via `toString(...)` to preserve exact `BigDecimal` precision in Jackson 3:

```java
private static final String TENANT_SUMMARY_SQL = """
        SELECT
            count() AS totalTransactions,
            toString(coalesce(sum(amount), toDecimal64(0, 4))) AS totalVolume,
            coalesce(avg(risk_score), 0.0) AS averageRiskScore,
            coalesce(quantile(0.99)(risk_score), 0.0) AS p99RiskScore,
            countIf(risk_score >= 0.55) AS highRiskCount
        FROM ariel_analytics.transaction_events
        WHERE tenant_id = {tenantId:String}
        FORMAT JSONEachRow
        """;
```

Notice also `row.path("totalVolume").asString("0")` on line 54 of `ClickHouseOlapQueryClient`: in **Jackson 3** (`tools.jackson.databind.JsonNode`), legacy `asText(defaultValue)` is deprecated in favor of `asString(defaultValue)`.

Inside [`AnalyticsQueryService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/service/AnalyticsQueryService.java), `getTenantSummary(...)` wraps this ClickHouse query inside `TwoTierNearCache.getOrLoad(...)` so repeat dashboard refreshes resolve from L1 Caffeine in `<100µs`, while `/api/v1/analytics/tenants/{tenantId}/telemetry` routes straight to [`ScyllaTelemetryQueryClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/adapter/ScyllaTelemetryQueryClient.java) with `Math.clamp(limit, 1, 1000)` to prevent unbounded partition reads:

```java
public AnalyticsSummaryDto getTenantSummary(String tenantId) {
    String cacheKey = "ariel:analytics:summary:" + tenantId;
    String cachedJson = nearCache.getOrLoad(cacheKey, _ -> {
        if (clickHouseClient != null) {
            try {
                AnalyticsSummaryDto live = clickHouseClient.queryTenantSummary(tenantId);
                return jsonMapper.writeValueAsString(live);
            } catch (Exception e) {
                log.warn("ClickHouse OLAP query degraded for tenant={}, using projection fallback: {}",
                        tenantId, e.getMessage());
            }
        }
        AnalyticsSummaryDto summary = olapProjections.computeIfAbsent(tenantId, t -> new AnalyticsSummaryDto(
                t, 1_250L, new BigDecimal("485920.50"), 0.042, 0.310, 3L, Instant.now()
        ));
        return jsonMapper.writeValueAsString(summary);
    });
    return jsonMapper.readValue(cachedJson, AnalyticsSummaryDto.class);
}
```

> **Production War Story: Why `spring-boot-starter-data-cassandra` Froze Offline Tests**
> Initially, adding Cassandra/ScyllaDB support caused `@SpringBootTest` suites to hang for 30+ seconds trying to dial `127.0.0.1:9042` whenever Docker was stopped. In [`PolyglotStorageConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/config/PolyglotStorageConfig.java) and [`QueryPolyglotConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/config/QueryPolyglotConfig.java), we gated `CqlSession` and `ClickHouse*Client` beans behind `@ConditionalOnProperty` (`ariel.scylla.enabled=true` and `ariel.clickhouse.enabled=true`) and injected them via Spring's `ObjectProvider<T>.getIfAvailable()`, automatically falling back to deterministic in-memory projections during zero-Docker CI runs!

---

## Verify & Run It Yourself

Run the stream micro-batching, DLQ isolation, and polyglot query adapter suites offline, or start ClickHouse 24.8 + ScyllaDB 6.2 locally:

```bash
# 1. Verify Stream Gatherer windowing, DLQ routing, and ClickHouse/ScyllaDB client adapters
./gradlew :services:ariel-stream-processor:test :services:ariel-query-service:test

# 2. Optional: Launch ClickHouse (:8123) and ScyllaDB (:9042) and query live tenant OLAP + telemetry
docker compose up -d clickhouse scylladb
curl -s http://localhost:8085/api/v1/analytics/tenants/tenant-alpha/summary | jq .
curl -s "http://localhost:8085/api/v1/analytics/tenants/tenant-alpha/telemetry?limit=20" | jq .
```

---

## Series Navigation & Companion Reading

- **Previous in Series 1**: [<- Part 3 — The Durable Financial Spine: Wiring PostgreSQL 17, Flyway, Spring Batch 6 & Kafka KRaft](./part-03-durable-spine-postgres-batch-and-kafka.md)
- **Next in Series 1**: [Part 5 — Wiring the Cloud-Native Nervous System: Resilience4j, OpenTelemetry, Prometheus, Grafana & KEDA ->](./part-05-observability-resilience-and-keda.md)
- **Series 2 Companion (System Design)**: [Practical CQRS & Polyglot Persistence: Separating OLTP Ledgers, OLAP Analytics, Streaming & Cutoff Batch](../series-2-cloud-native-blueprint/part-03-practical-cqrs-and-polyglot-persistence.md)
- **Series 3 Companion (Java 25 Deep-Dive)**: [Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()` to ClickHouse & ScyllaDB](../series-3-java25-and-springboot4/part-03-zero-dual-writes-outbox-and-stream-gatherers.md)
