# Technical Specification & Module Blueprint — Project Ariel

This document serves as the technical blueprint for **Project Ariel**, detailing its **12-module dependency graph**, **component contracts**, **deployment & observability artifacts**, and **automated verification suite**.

---

## 1. Platform Objectives & Verified Engineering Targets

- **High Availability (`99.99%+` SLA)** & **Ultra-Low Latency (`< 15ms` P99 Fast Path)** powered by **Java 25 Virtual Threads**, **Structured Concurrency (`StructuredTaskScope.open(...)`)**, **Scoped Values (`ScopedValue`)**, **Stream Gatherers (`Gatherers.windowFixed`)**, and **Generational ZGC** (`-XX:+UseZGC`).
- **Two-Tier Near-Cache (`L1 Caffeine` + `L2 Redis 8 / Valkey`)** with single-flight `CompletableFuture` stampede coalescing, cluster-wide Redis Pub/Sub L1 invalidation (`NearCacheInvalidationSubscriber`), and atomic Lua **`Idempotency-Key`** barriers.
- **Zero Dual-Write Event Backbone (`Apache Kafka KRaft` + `SKIP LOCKED` Transactional Outbox)** with verified broker ISR acknowledgments (`acks=all`) and Dead Letter Queue (`ariel.dlq` / `ariel.batch.dlq`) quarantine.
- **Polyglot Persistence & High-Speed Batch Engine**:
  - **PostgreSQL 17**: ACID ledger, `FOR UPDATE SKIP LOCKED` outbox, and **Spring Batch 6** metadata/settlement tables (Flyway-managed).
  - **Redis 8 / Valkey**: L2 distributed cache, velocity counters, idempotency locks, Lua token buckets, and Pub/Sub invalidation bus.
  - **ScyllaDB / Cassandra**: Partition-scoped `UNLOGGED BATCH` CQL telemetry store keyed by `((tenant_id, bucket_day), occurred_at DESC)`.
  - **ClickHouse**: HTTP `JSONEachRow` streaming into monthly-partitioned `MergeTree` tables with parameterized `{tenantId:String}` OLAP queries.
- **Production Operations**: Micrometer-bound **Resilience4j** registries (`ArielResilienceProperties`), multi-stage Java 25 **AppCDS** Docker build (`Dockerfile.java25-cds`), **OpenTelemetry + Grafana Loki 3.2 + Prometheus + Grafana** metrics/traces/logs stack, **Kubernetes HPA + CronJob + KEDA** manifests, and **GitHub Actions CI**.

---

## 2. 12-Module Dependency Graph

```mermaid
flowchart TD
    subgraph BuildLogic["Gradle 9.5 Groovy Convention Layer"]
        VC["gradle/libs.versions.toml\n(Spring Boot 4.1.2, Spring Batch 6.0.6, Java 25)"]
        CONV["buildSrc\n(ariel.java25-conventions\nariel.spring-boot-service)"]
    end

    subgraph SharedLibs["Shared Platform Starters (libs/*)"]
        DOM["libs:ariel-common-domain\n(Records, Sealed RiskDecision, ScopedValue)"]
        OBS["libs:ariel-observability-starter\n(Correlation Filter, RFC 9457, Resilience4j Micrometer)"]
        CAC["libs:ariel-cache-starter\n(TwoTierNearCache, Pub/Sub Subscriber, Lua Idempotency)"]
        OUT["libs:ariel-outbox-starter\n(Propagation.MANDATORY Outbox + SKIP LOCKED Relay)"]
    end

    subgraph Services["Cloud-Native Microservices (services/*)"]
        GW["services:ariel-edge-gateway (:8080)\n(Lua Rate Limiter & Circuit-Broken Routing)"]
        ING["services:ariel-ingestion-service (:8081)\n(Idempotency Barrier & Fast-Path Orchestrator)"]
        RSK["services:ariel-risk-engine (:8082)\n(StructuredTaskScope Parallel Risk Engine)"]
        LDG["services:ariel-ledger-service (:8083)\n(ACID Balance, Ledger & Transactional Outbox)"]
        STR["services:ariel-stream-processor (:8084)\n(Kafka Gatherers -> ScyllaDB CQL & ClickHouse HTTP)"]
        QRY["services:ariel-query-service (:8085)\n(CQRS Read API over ClickHouse, ScyllaDB & Near-Cache)"]
        BAT["services:ariel-batch-processor (:8086)\n(Spring Batch 6 Virtual Thread Partitions & Keyset Seek)"]
    end

    subgraph Verification["Governance, Performance Lab, Load & Chaos Suite (tests/*)"]
        TST["tests:ariel-load-and-chaos-tests\n(10k VT, 50k Batch, HdrHistogram CO, JFR Pinning/ZGC, SQL EXPLAIN, USL, 4 Chaos, Arch Governance)"]
    end

    CONV --> SharedLibs & Services & Verification
    DOM --> OBS & CAC & OUT
    DOM & OBS & CAC --> GW & ING & RSK & STR & QRY
    DOM & OBS & OUT --> LDG
    DOM & OBS & CAC & OUT --> BAT
    SharedLibs & Services --> TST
```

---

## 3. Module-by-Module Technical Specification

### 3.1 Build Conventions (`buildSrc` & Version Catalog)
- [`settings.gradle`](../settings.gradle) & [`build.gradle`](../build.gradle): Root multi-project configuration (`io.ariel`, Gradle `9.5.0` Groovy DSL).
- [`gradle/libs.versions.toml`](../gradle/libs.versions.toml): Single source of truth (`springBoot = "4.1.2"`, `resilience4j = "2.3.0"`, `caffeine = "3.2.0"`).
- [`ariel.java25-conventions.gradle`](../buildSrc/src/main/groovy/ariel.java25-conventions.gradle): Enforces `JavaLanguageVersion.of(25)`, `--enable-preview`, `-parameters`, `-XX:+UseZGC`, and JUnit Platform launcher.
- [`ariel.spring-boot-service.gradle`](../buildSrc/src/main/groovy/ariel.spring-boot-service.gradle): Wires Spring Boot Actuator, Micrometer Prometheus, OpenTelemetry, and ZGC runtime flags.

### 3.2 Shared Platform Starters (`libs/*`)
- **[`libs:ariel-common-domain`](../libs/ariel-common-domain)**:
  - `RequestContext` & `RequestContextHolder` (`ScopedValue<RequestContext>`).
  - Immutable Java 25 `record` contracts (`TransactionCommand`, `TransactionReceipt`, `RiskEvaluationRequest`, `LedgerEntryDto`, `ValidatedTransactionEvent`, `AnalyticsSummaryDto`, `BulkTransactionItem`, `BatchJobLaunchRequest`, `BatchJobExecutionDto`, `TenantSettlementSummaryDto`) and `sealed interface RiskDecision`.
- **[`libs:ariel-observability-starter`](../libs/ariel-observability-starter)**:
  - `ScopedValueCorrelationFilter` (`ScopedValue` + SLF4J `MDC`), outbound `ClientHttpRequestInitializer` header propagation, `GlobalProblemDetailExceptionHandler` (RFC 9457), `ArielResilienceProperties` binding `CircuitBreakerRegistry` & `BulkheadRegistry` to Micrometer, and `ArielOpenTelemetryLogbackAppender` + `ArielStructuredLogCustomizer` centralized OTLP/ECS logging.
- **[`libs:ariel-cache-starter`](../libs/ariel-cache-starter)**:
  - `TwoTierNearCache` (Caffeine L1 + Redis L2 + single-flight stampede protection), `NearCacheInvalidationSubscriber` (Virtual-Thread `RedisMessageListenerContainer`), and `RedisIdempotencyService` (atomic Lua `SET NX PX`).
- **[`libs:ariel-outbox-starter`](../libs/ariel-outbox-starter)**:
  - `OutboxEventEntity`, `OutboxEventRepository` (`lockNextUnpublishedBatch` with `PESSIMISTIC_WRITE` + `SKIP LOCKED`), `TransactionalOutboxPublisher` (`Propagation.MANDATORY`), and `OutboxRelayWorker` (verified Kafka `sendFuture.get(...)` acks).

### 3.3 Synchronous, Streaming, CQRS & Batch Microservices (`services/*`)
- **[`services:ariel-edge-gateway`](../services/ariel-edge-gateway) (`:8080`)**: `RedisTokenBucketRateLimiter` + `EdgeGatewayController` + `@HttpExchange` downstream clients.
- **[`services:ariel-ingestion-service`](../services/ariel-ingestion-service) (`:8081`)**: `IngestionOrchestrationUseCase` coordinating idempotency, bulkhead/circuit-broken risk checks, and ledger commits.
- **[`services:ariel-risk-engine`](../services/ariel-risk-engine) (`:8082`)**: `ParallelRiskEvaluationService` running 3 concurrent checks via `StructuredTaskScope.open(...)`.
- **[`services:ariel-ledger-service`](../services/ariel-ledger-service) (`:8083`)**: `LedgerCommandService` + Flyway `V1__init_ledger_and_outbox.sql` + `@Version` optimistic locking.
- **[`services:ariel-stream-processor`](../services/ariel-stream-processor) (`:8084`)**: `ValidatedTransactionStreamProcessor` (`Gatherers.windowFixed(100)`) + `PolyglotAnalyticsSink` + `ClickHouseHttpSinkClient` + `ScyllaCqlTelemetrySinkClient` + `ariel.dlq`.
- **[`services:ariel-query-service`](../services/ariel-query-service) (`:8085`)**: `AnalyticsQueryService` + `ClickHouseOlapQueryClient` + `ScyllaTelemetryQueryClient` (`/summary` & `/telemetry`).
- **[`services:ariel-batch-processor`](../services/ariel-batch-processor) (`:8086`)**: `ArielBatchJobsConfig` + `BucketRangePartitioner` + `KeysetStagingItemReader` + `BatchDeadLetterSkipListener` (`PROPAGATION_REQUIRES_NEW`) + Flyway `db/batch-migration/V1__init_batch_tables.sql`.

### 3.4 Deployment, Observability & CI/CD Artifacts
- [`docker-compose.yml`](../docker-compose.yml) & [`deploy/observability/`](../deploy/observability/): PostgreSQL 17, Valkey 8, Kafka KRaft 3.9, ScyllaDB 6.2, ClickHouse 24.8, Grafana Loki 3.2 (`:3100`), OpenTelemetry Collector (`:4318`), Prometheus (`:9090`), and Grafana (`:3000`).
- [`deploy/docker/Dockerfile.java25-cds`](../deploy/docker/Dockerfile.java25-cds): Multi-stage layered Spring Boot extraction + Java 25 AppCDS archive training (`-XX:ArchiveClassesAtExit`) + unprivileged `ariel:10001` runtime.
- [`deploy/k8s/`](../deploy/k8s/): Multi-AZ `Deployment` + `HorizontalPodAutoscaler` (`ariel-deployments-and-hpa.yaml`), Kafka lag `ScaledObject` (`ariel-keda-kafka-scaler.yaml`), and `00:15 UTC` settlement `CronJob` (`ariel-batch-cronjob-and-keda.yaml`).
- [`.github/workflows/ci.yml`](../.github/workflows/ci.yml): Automated Temurin JDK 25 + Gradle 9.5 CI workflow running on Node 24 GitHub Actions.

---

## 4. Verification Commands

```bash
# 1. Execute all unit, integration, governance, load & chaos suites across all 12 modules:
./gradlew check --no-daemon

# 2. Re-render PlantUML architecture diagrams (SVG + PNG):
plantuml -DPLANTUML_LIMIT_SIZE=8192 -tsvg docs/architecture/*.puml
plantuml -DPLANTUML_LIMIT_SIZE=8192 -tpng docs/architecture/*.puml
```

---

*Back to [README](../README.md) • See [Architecture Deep-Dive](architecture/architecture-deep-dive.md)*
