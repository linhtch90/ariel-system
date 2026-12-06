# Changelog

All notable changes to **Project Ariel** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [1.2.0] - 2026-12-06

### Added
- **Redis Pub/Sub L1 Near-Cache Invalidation** (`libs:ariel-cache-starter`): Added `NearCacheInvalidationSubscriber` and Virtual-Thread `RedisMessageListenerContainer` (`ariel:cache:invalidation`) so horizontally scaled pods immediately evict stale L1 Caffeine entries on cluster updates.
- **ClickHouse & ScyllaDB Production Adapters** (`services:ariel-stream-processor`, `services:ariel-query-service`):
  - `ClickHouseHttpSinkClient` (`MergeTree` DDL initialization + native HTTP `JSONEachRow` NDJSON micro-batch streaming) and `ClickHouseOlapQueryClient` (injection-safe `{tenantId:String}` binding + `quantile(0.99)` aggregations).
  - `ScyllaCqlTelemetrySinkClient` (partition-grouped `UNLOGGED BATCH` CQL writes by `(tenant_id, bucket_day)`) and `ScyllaTelemetryQueryClient`, exposed via `GET /api/v1/analytics/tenants/{tenantId}/telemetry`.
- **Externalized Micrometer-Bound Resilience4j Registries** (`libs:ariel-observability-starter`): Added `ArielResilienceProperties` (`@ConfigurationProperties(prefix = "ariel.resilience")`) and Spring-managed `CircuitBreakerRegistry` + `BulkheadRegistry` bound to Prometheus/Micrometer via `TaggedCircuitBreakerMetrics` and `TaggedBulkheadMetrics`.
- **Containerization, Observability & CI/CD**:
  - Added multi-stage Java 25 Layered Boot + AppCDS + Generational ZGC image (`deploy/docker/Dockerfile.java25-cds`).
  - Added OpenTelemetry Collector (`:4318`), Prometheus (`:9090`), and Grafana (`:3000`) to `docker-compose.yml` and `deploy/observability/*`.
  - Added Node 24-native GitHub Actions CI pipeline (`.github/workflows/ci.yml`) executing full 12-module builds, governance checks, and Virtual Thread benchmarks on Temurin JDK 25.
- **Open-Source Community Documentation**: Added `CONTRIBUTING.md`, `SECURITY.md`, and `CHANGELOG.md`, and synchronized all PlantUML diagrams and developer guides.

### Changed
- **Non-Competing Multi-Pod Outbox Relay** (`libs:ariel-outbox-starter`): Upgraded `OutboxRelayWorker` to lock batches with `PESSIMISTIC_WRITE` + `SKIP LOCKED` (`jakarta.persistence.lock.timeout = -2`) and await `sendFuture.get(...)` Kafka broker ISR acknowledgment before marking events published.

---

## [1.1.0] - 2026-12-06

### Added
- **High-Performance Partitioned Batch Engine** (`services:ariel-batch-processor`, Port `8086`):
  - Built on **Spring Batch 6.0.6** and **Java 25 Virtual Thread Partitions** (`BucketRangePartitioner` + `TaskExecutorPartitionHandler`).
  - Implemented $O(1)$ **Keyset (Seek) Pagination** (`KeysetStagingItemReader`) with `ExecutionContext` checkpointed restartability (`ariel.keyset.lastSeenSeq`).
  - Added 3 production batch jobs: `bulkTransactionIngestionJob`, `dailySettlementReconciliationJob` (parallel `StructuredTaskScope` EOD tenant reconciliation), and `outboxHousekeepingJob`.
  - Added fault-tolerant skip handling (`BatchDeadLetterSkipListener`) isolating poison-pill records in `batch_dead_letters` via `PROPAGATION_REQUIRES_NEW` and publishing alerts to `ariel.batch.dlq`.
- **50,000-Record Virtual Thread Batch Benchmark**: Added `HighVolumeBatchProcessingBenchmarkTest` (`~22,300+ records/sec` across 8 partitions) in `tests:ariel-load-and-chaos-tests`.
- **Kubernetes Batch Manifests & Developer Guide**: Added `deploy/k8s/ariel-batch-cronjob-and-keda.yaml` and [Guide 07 — High-Performance Batch Processing](docs/developer-guide/07-high-performance-batch-processing.md).

---

## [1.0.0] - 2026-11-16

### Added
- **Initial 11-Module Cloud-Native Platform** on **Java 25 LTS**, **Spring Boot 4.1.2**, and **Gradle 9.5 (Groovy DSL)**:
  - **4 Shared Platform Starters**: `ariel-common-domain` (`ScopedValue<RequestContext>`, `sealed interface RiskDecision`), `ariel-observability-starter` (RFC 9457 `ProblemDetail` + header propagation), `ariel-cache-starter` (`TwoTierNearCache` L1 Caffeine + L2 Redis + Lua `RedisIdempotencyService`), and `ariel-outbox-starter` (`Propagation.MANDATORY` Transactional Outbox).
  - **6 Core & Streaming Microservices**: `ariel-edge-gateway` (`:8080`), `ariel-ingestion-service` (`:8081`), `ariel-risk-engine` (`:8082`), `ariel-ledger-service` (`:8083`), `ariel-stream-processor` (`:8084`), and `ariel-query-service` (`:8085`).
  - **High-Load, System Limits, Chaos & Governance Suite** (`tests:ariel-load-and-chaos-tests`): 10,000-request Virtual Thread benchmark (`>21,000 RPS`, `<15ms P99`), 4 Chaos fault-injection experiments, Grafana k6 autoscaling script, Kubernetes HPA + KEDA manifests, PlantUML architecture diagrams, and Junior-to-Senior Developer Guides (`01`–`06`).
