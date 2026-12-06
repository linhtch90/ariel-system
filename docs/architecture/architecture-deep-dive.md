# Architecture Deep-Dive — Project Ariel

This document explains the **domain rationale**, **service boundaries across all 7 microservices**, **streaming vs. micro-batching vs. partitioned batch trade-offs**, **near-cache coherence**, and **polyglot persistence strategy** behind **Project Ariel**.

---

## 1. Domain Overview: Why Build Project Ariel?

Modern cloud-native platforms in fintech, digital commerce, telecommunications, and high-frequency telemetry face a fundamental architectural tension:

1. **Strict Transactional Fast Path (`< 15ms P99`)**:
   - Every incoming checkout or payment command must be rate-limited per tenant, deduplicated (`Idempotency-Key`), evaluated for fraud/risk across velocity counters and rule graphs, and committed to an authoritative ACID ledger with **zero data loss (`RPO = 0`)** and **`99.99%+` availability**.
2. **Massive Analytical, Settlement & Telemetry Volume (Petabyte Scale)**:
   - Every transaction produces audit trails, rolling risk KPIs, End-of-Day (EOD) financial settlement obligations, and billion-row OLAP projections that must be processed and queried in sub-seconds—without ever contending with live customer checkouts.

**Project Ariel** resolves this tension by combining **CQRS (Command Query Responsibility Segregation)**, **Two-Tier Near-Caching with Redis Pub/Sub Invalidation**, the **`SKIP LOCKED` Transactional Outbox Pattern**, **Java 25 Stream Gatherers Micro-Batching**, **Partitioned Spring Batch 6**, and **Polyglot Persistence** on **Java 25 LTS** and **Spring Boot v4.1.2**.

---

## 2. Deep-Dive into the 7 Microservices

### 2.1 `ariel-edge-gateway` (Port `8080`)
- **Role**: Perimeter API Gateway and multi-tenant traffic shield.
- **Why it exists**: Isolates internal microservices from noisy-neighbor bursts, malformed payloads, and cascading downstream timeouts.
- **Key Mechanics**:
  - **Atomic Redis Lua Token-Bucket Rate Limiter** ([`RedisTokenBucketRateLimiter`](../../services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java)): Evaluates tenant burst quotas in a single Redis round-trip (`<0.5ms`), emitting `X-RateLimit-Remaining` headers or RFC 9457 `HTTP 429 Too Many Requests` `ProblemDetail` responses.
  - **Context Binding & Circuit-Broken Routing**: Binds `X-Correlation-Id`, `X-Tenant-Id`, and `Idempotency-Key` into Java 25 `ScopedValue<RequestContext>` and routes downstream via Spring 7 `@HttpExchange` interfaces wrapped in Micrometer-instrumented Resilience4j circuit breakers.

### 2.2 `ariel-ingestion-service` (Port `8081`)
- **Role**: Frontline synchronous command coordinator.
- **Why it exists**: Guarantees **100% idempotent command execution** even when mobile apps or partner gateways aggressively retry timed-out requests.
- **Key Mechanics**:
  - **Idempotency Barrier** ([`RedisIdempotencyService`](../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java)): Executes an atomic Lua `SET NX PX` lock (`__IN_PROGRESS__` $\rightarrow$ 24h completed JSON receipt). Duplicate retries replay in `<1ms` (`HTTP 200 OK`, `idempotentReplay: true`); concurrent in-flight duplicates receive `HTTP 409 Conflict` (`DUPLICATE_IN_FLIGHT_REQUEST`).
  - **Exhaustive Fast-Path Orchestration**: Calls `ariel-risk-engine` protected by `SemaphoreBulkhead` + `CircuitBreaker`, matches exhaustively over `sealed interface RiskDecision`, and commits approved commands to `ariel-ledger-service`.

### 2.3 `ariel-risk-engine` (Port `8082`)
- **Role**: Sub-5ms parallel fraud, compliance, and routing engine.
- **Why it exists**: Blocks fraudulent, sanctioned, or over-limit transactions *before* any ledger balance is touched.
- **Key Mechanics**:
  - **Java 25 Structured Concurrency** (`StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(), cf -> cf.withTimeout(...))`): Spawns 3 child Virtual Threads with automatic zero-copy `ScopedValue` inheritance:
    1. **Account Velocity Check**: Queries/increments rolling spending counters in Redis (`L2`).
    2. **Tenant Rule Graph Evaluation**: Reads hot tenant compliance tiers from pod-local **Caffeine (`L1`)** (`<100µs`).
    3. **Heuristic Anomaly Scorer**: Evaluates amount thresholds, region risk, and device fingerprint trust.
  - Degrades safely to `RiskDecision.ManualReviewRequired` if a downstream dependency exceeds its strict deadline.

### 2.4 `ariel-ledger-service` (Port `8083`)
- **Role**: Authoritative ACID financial system of record.
- **Why it exists**: Enforces strict accounting integrity and **eliminates dual-write bugs** between PostgreSQL and Apache Kafka.
- **Key Mechanics**:
  - Updates `account_balances` with `@Version` optimistic locking and appends immutable `ledger_entries` in **PostgreSQL 17** (Flyway-managed).
  - **`SKIP LOCKED` Transactional Outbox**: [`TransactionalOutboxPublisher`](../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java) (`Propagation.MANDATORY`) stages `OutboxEventEntity` in the exact same ACID transaction. [`OutboxRelayWorker`](../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java) polls unpublished rows using `FOR UPDATE SKIP LOCKED` and awaits `sendFuture.get(...)` Kafka broker ISR acknowledgment (`acks=all`) before marking rows published.

### 2.5 `ariel-stream-processor` (Port `8084`)
- **Role**: High-throughput asynchronous Kafka consumer and polyglot sink router.
- **Why it exists**: Decouples analytical persistence from checkout latency and scales elastically with Kafka partition lag.
- **Key Mechanics**:
  - **Java 25 Stream Gatherers (`Gatherers.windowFixed(100)`)**: Slices continuous Kafka record batches into optimal 100-event micro-windows.
  - **Parallel Polyglot Sink Fan-Out**: Uses `StructuredTaskScope` to execute concurrent writes via [`ScyllaCqlTelemetrySinkClient`](../../services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java) (single-partition `UNLOGGED BATCH` CQL), [`ClickHouseHttpSinkClient`](../../services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java) (`JSONEachRow` NDJSON into `MergeTree`), and Redis Pub/Sub L1 cache invalidation (`ariel:cache:invalidation`).
  - **Poison-Pill Quarantine (`ariel.dlq`)**: Malformed records are isolated into `ariel.dlq` without halting valid micro-batches.

### 2.6 `ariel-query-service` (Port `8085`)
- **Role**: Dedicated CQRS Read-Model API for merchant dashboards and audit trails.
- **Why it exists**: Guarantees analytical queries never contend for locks or I/O on the PostgreSQL OLTP ledger.
- **Key Mechanics**:
  - Queries parameterized real-time OLAP summaries (`quantile(0.99)`, revenue, high-risk counts) via [`ClickHouseOlapQueryClient`](../../services/ariel-query-service/src/main/java/io/ariel/query/adapter/ClickHouseOlapQueryClient.java) and daily time-series partitions via [`ScyllaTelemetryQueryClient`](../../services/ariel-query-service/src/main/java/io/ariel/query/adapter/ScyllaTelemetryQueryClient.java), fronted by `TwoTierNearCache`.

### 2.7 `ariel-batch-processor` (Port `8086`)
- **Role**: High-speed partitioned batch ingestion, EOD settlement reconciliation, and housekeeping engine.
- **Why it exists**: Handles bounded multi-million-row partner files and deterministic `00:15 UTC` accounting cutoffs at `22,000+ records/sec` without impacting live fast-path pods.
- **Key Mechanics**:
  - Combines **Spring Batch 6.0.6** with **Java 25 Virtual Thread Partitions** (`BucketRangePartitioner`), **$O(1)$ Keyset Seek Pagination** (`KeysetStagingItemReader` + `ExecutionContext` checkpoints), `PROPAGATION_REQUIRES_NEW` dead-letter quarantine (`ariel.batch.dlq`), and parallel `StructuredTaskScope` EOD tenant settlement aggregation.

---

## 3. The 4-Tier Hybrid Data Architecture (Streaming + Micro-Batch + Spring Batch + Lakehouse)

Rather than treating Streaming and Batch as mutually exclusive, **Project Ariel** orchestrates four complementary tiers:

1. **Continuous Event Streaming (`Apache Kafka KRaft`)**:
   - Committed transactions propagate immediately via the `SKIP LOCKED` Transactional Outbox for sub-second fraud velocity updates and event fan-out.
2. **In-Stream Micro-Batching (`Java 25 Gatherers.windowFixed(100)`)**:
   - Columnar and wide-column engines (**ClickHouse** & **ScyllaDB**) thrive on batched writes rather than single-row inserts. Micro-windowing continuous streams achieves **sub-200ms freshness** with **batch-level write efficiency**.
3. **Partitioned Operational Batch (`Spring Batch 6 + Keyset Seek`)**:
   - Bounded bulk partner payouts, daily `00:15 UTC` EOD settlement statements, and aged Outbox pruning run as checkpointed, restartable multi-partition jobs on `ariel-batch-processor`.
4. **Cold Lakehouse Archival (`Apache Iceberg on S3/MinIO`)**:
   - Multi-year regulatory retention, historical backfills, and ML fraud model training operate over immutable Parquet tables on object storage.

---

## 4. Polyglot Persistence Matrix

| Data Store | Role in Project Ariel | Production Adapter / Pattern | Architectural Rationale |
| :--- | :--- | :--- | :--- |
| **Caffeine (L1 Cache)** | Pod-local in-memory hot cache (`<100µs`) | `TwoTierNearCache` + `NearCacheInvalidationSubscriber` | Zero network or serialization overhead for hot tenant rules and repeated reads. |
| **Redis 8 / Valkey (L2)** | Shared cache, Lua idempotency locks, rate limits, Pub/Sub | `RedisIdempotencyService`, `RedisTokenBucketRateLimiter` | Sub-millisecond coordination and Pub/Sub cache coherence across `100+` pods. |
| **PostgreSQL 17** | ACID Ledger, `SKIP LOCKED` Outbox & Spring Batch repository | JPA `@Version`, `PESSIMISTIC_WRITE` (`timeout=-2`), `KeysetStagingItemReader` | Strict ACID guarantees for financial balances, zero-dual-write outbox, and checkpointed batch metadata. |
| **ScyllaDB / Cassandra** | High-velocity time-series telemetry & audit log | `ScyllaCqlTelemetrySinkClient` (`UNLOGGED BATCH` by `(tenant_id, bucket_day)`) | Masterless wide-column ring scales write IOPS linearly without cross-partition lock contention. |
| **ClickHouse** | Real-time columnar OLAP analytics engine | `ClickHouseHttpSinkClient` (`JSONEachRow` `MergeTree`) & `ClickHouseOlapQueryClient` | Vectorized columnar compression computes `SUM`, `AVG`, and `quantile(0.99)` over billions of rows in milliseconds. |
| **Apache Iceberg** | Petabyte cold data lakehouse | Parquet EOD settlement & audit archival | Cost-efficient object storage with schema evolution and time-travel queries for ML and compliance. |

---

*Back to [README](../../README.md) • Continue to [Technical Specification & Module Graph](../implementation_plan.md)*
