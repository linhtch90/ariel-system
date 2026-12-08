# Project Ariel — Master Study Guide & Senior/Staff Engineering Syllabus

While [`00-editorial-roadmap.md`](00-editorial-roadmap.md) organizes Project Ariel's **30 technical articles** for DEV.to publication, **this guide is designed for the learner**.

Use this syllabus as a structured, end-to-end engineering curriculum—from **building your first Spring Boot microservice** all the way to **clearing Senior and Staff Backend / Distributed Systems bars at top fintechs, payment processors, and high-growth venture firms**.

---

## 1. How to Study With This Repository (Read $\rightarrow$ Trace $\rightarrow$ Break $\rightarrow$ Defend)

Passive reading builds familiarity; **active falsification** builds Staff-level intuition. For every milestone below, follow a four-step loop:

1. **Read the Conceptual & Architectural Post** in `docs/blog-series/` alongside its companion guide in `docs/developer-guide/`.
2. **Trace the Exact Production Classes** linked in each module (every blog claim maps 1-to-1 to compiled Java 25 / Spring Boot 4.1.2 code).
3. **Run & Break the Automated Test / Benchmark** (`./gradlew ...`) in **Section 4 (Hands-On Chaos & Failure Labs)** to watch invariants fail when a safeguard is removed.
4. **Answer the Design Defense Prompts** in **Section 5** out loud or on a whiteboard—without looking at the code—including capacity math from **Section 3**.

### Placement Diagnostic: Where Should You Start?

| Current Experience Level | Start At | Primary Goal |
| :--- | :--- | :--- |
| **New to Spring Boot or Microservices** *(Students, Bootcamp grads, Monolith devs)* | **Milestone 1 (`Series 0`)** | Build clean REST services, understand DB-per-service + Outbox, Kafka consumers, batch timers, and Prometheus/Loki observability. |
| **Mid-Level Backend Engineer** *(2–4 yrs building CRUD services)* | **Milestone 2 (`Series 1`)** | Master how 10+ production tools (Gradle `buildSrc`, Caffeine+Redis, Postgres+Flyway+Batch, ClickHouse+ScyllaDB, OTel+Loki+KEDA) wire together. |
| **Senior Backend / Systems Candidate** *(Targeting Stripe, Adyen, Revolut, Series B–D Startups)* | **Milestone 3 (`Series 2`)** *(skim Milestone 2 first)* | Defend bounded contexts, `<15ms P99` latency budgets, CQRS trade-offs, zero-2PC invariants, 5-layer zero-Docker testing, and Multi-AZ K8s. |
| **Staff / Principal JVM & Performance Engineer Track** | **Milestones 4 & 5 (`Series 3` & `Series 4`) + Sections 3–6** | Master Java 25 Virtual Threads, Coordinated Omission (`HdrHistogram` `P99.99`), programmatic JFR Flame Graphs, Generational ZGC/AppCDS physics, SQL `EXPLAIN` plans, and USL saturation knees. |

---

## 2. The 5-Milestone Curriculum (All 30 Articles + 7 Developer Guides)

### Milestone 1 — Foundations: Spring Boot Microservices from Scratch (`Junior -> Mid-Level`)
*Companion Repo Guides*: [`01-onboarding-and-quickstart.md`](../developer-guide/01-onboarding-and-quickstart.md) • [`02-business-domain-and-scenarios.md`](../developer-guide/02-business-domain-and-scenarios.md)

| Order | Study Reading | Core Competency Unlocked | Code & Test To Trace |
| :---: | :--- | :--- | :--- |
| **1.1** | [Series 0, Part 1 — From Monolith to Microservices](series-0-springboot-microservices-for-beginners/part-01-from-monolith-to-microservices.md) | Decomposing by capability & latency SLA (not DB tables); sync HTTP fast path vs. async event path. | [`settings.gradle`](../../settings.gradle) |
| **1.2** | [Series 0, Part 2 — Your First Spring Boot Microservice](series-0-springboot-microservices-for-beginners/part-02-your-first-springboot-microservice.md) | Virtual Threads in 1 YAML line, immutable Java `record` DTOs, Bean Validation, RFC 9457 `ProblemDetail`. | [`TransactionCommand.java`](../../libs/ariel-common-domain/src/main/java/io/ariel/common/domain/TransactionCommand.java) • [`GlobalProblemDetailExceptionHandler.java`](../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java) |
| **1.3** | [Series 0, Part 3 — Database-Per-Service & Distributed Transactions](series-0-springboot-microservices-for-beginners/part-03-database-per-service-and-distributed-transactions.md) | Private Flyway schemas, `@Version` optimistic locking, why 2PC fails, eliminating Dual-Write bugs via Outbox. | [`LedgerCommandService.java`](../../services/ariel-ledger-service/src/main/java/io/ariel/ledger/service/LedgerCommandService.java) • [`TransactionalOutboxPublisher.java`](../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java) |
| **1.4** | [Series 0, Part 4 — Inter-Service HTTP (`@HttpExchange`) vs. gRPC & Gateways](series-0-springboot-microservices-for-beginners/part-04-inter-service-http-vs-grpc-and-api-gateway.md) | Defending HTTP/JSON vs. gRPC trade-offs, declarative `@HttpExchange`, auto-propagating `X-Correlation-Id`, API Gateway perimeter. | [`FastPathClientsConfig.java`](../../services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/client/FastPathClientsConfig.java) • [`EdgeGatewayController.java`](../../services/ariel-edge-gateway/src/main/java/io/ariel/gateway/web/EdgeGatewayController.java) |
| **1.5** | [Series 0, Part 5 — Caching & Kafka Stream Processing](series-0-springboot-microservices-for-beginners/part-05-caching-and-kafka-stream-processing.md) | Kafka partitions/consumer groups, `@KafkaListener` micro-batches, poison-pill Dead-Letter Queues (`ariel.dlq`), L1/L2 caching. | [`ValidatedTransactionStreamProcessor.java`](../../services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java) • [`TwoTierNearCache.java`](../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java) |
| **1.6** | [Series 0, Part 6 — Batch Jobs & Distributed Timer Handling](series-0-springboot-microservices-for-beginners/part-06-batch-jobs-and-timer-handling.md) | Stream vs. Batch, Spring Batch 6 chunk checkpoints, why multi-pod `@Scheduled(cron)` duplicates work, K8s `CronJob` triggers. | [`ArielBatchJobsConfig.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java) • [`ariel-batch-cronjob-and-keda.yaml`](../../deploy/k8s/ariel-batch-cronjob-and-keda.yaml) |
| **1.7** | [Series 0, Part 7 — Monitoring & Centralized Logging Setup](series-0-springboot-microservices-for-beginners/part-07-monitoring-setup-prometheus-otel-grafana.md) | End-to-end Actuator + Micrometer + OpenTelemetry + Prometheus + Grafana Loki 3.2 setup; PromQL & LogQL incident forensics. | [`ArielOpenTelemetryLogbackAppender.java`](../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielOpenTelemetryLogbackAppender.java) • [`otel-collector-config.yaml`](../../deploy/observability/otel-collector-config.yaml) |
| **1.8** | [Series 0, Part 8 — Testing & Running Microservices Locally](series-0-springboot-microservices-for-beginners/part-08-testing-and-running-microservices-locally.md) | Zero-Docker unit/`MockMvc`/`@MockitoBean`/H2 tests for daily speed + full `docker compose` verification. | [`IngestionControllerIntegrationTest.java`](../../services/ariel-ingestion-service/src/test/java/io/ariel/ingestion/web/IngestionControllerIntegrationTest.java) |

---

### Milestone 2 — Full-Stack Integration: Anatomy of a Modern Fintech Stack (`Mid -> Senior`)
*Companion Repo Guides*: [`03-java25-springboot4-codebase-tour.md`](../developer-guide/03-java25-springboot4-codebase-tour.md) • [`04-extending-and-maintaining-guide.md`](../developer-guide/04-extending-and-maintaining-guide.md)

| Order | Study Reading | Core Competency Unlocked | Code & Infrastructure To Trace |
| :---: | :--- | :--- | :--- |
| **2.1** | [Series 1, Part 1 — The Build & Runtime Backbone](series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md) | Zero-drift `libs.versions.toml` + `buildSrc` convention plugins, 4 internal starters, Java 25 AppCDS `<2s` Docker images. | [`ariel.java25-conventions.gradle`](../../buildSrc/src/main/groovy/ariel.java25-conventions.gradle) • [`Dockerfile.java25-cds`](../../deploy/docker/Dockerfile.java25-cds) |
| **2.2** | [Series 1, Part 2 — The Sub-Millisecond Memory Layer](series-1-anatomy-of-the-stack/part-02-sub-millisecond-edge-and-memory-layer.md) | Atomic Redis Lua token buckets & idempotency barriers, `CompletableFuture` single-flight near-cache, Redis Pub/Sub L1 eviction. | [`RedisIdempotencyService.java`](../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java) • [`NearCacheInvalidationSubscriber.java`](../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java) |
| **2.3** | [Series 1, Part 3 — The Durable Financial Spine](series-1-anatomy-of-the-stack/part-03-durable-spine-postgres-batch-and-kafka.md) | Namespaced Flyway histories, `FOR UPDATE SKIP LOCKED` multi-pod Outbox relay (`acks=all`), `REQUIRES_NEW` batch DLQs. | [`OutboxEventRepository.java`](../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxEventRepository.java) • [`OutboxRelayWorker.java`](../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java) |
| **2.4** | [Series 1, Part 4 — Analytical Power Duo: ClickHouse *and* ScyllaDB](series-1-anatomy-of-the-stack/part-04-analytical-power-duo-clickhouse-and-scylladb.md) | Why columnar OLAP (`MergeTree` `quantile(0.99)`) and wide-column time-series (`UNLOGGED BATCH` CQL) complement each other. | [`ClickHouseHttpSinkClient.java`](../../services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java) • [`ScyllaCqlTelemetrySinkClient.java`](../../services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java) |
| **2.5** | [Series 1, Part 5 — Wiring the Cloud-Native Nervous System](series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md) | Closed-loop Micrometer-bound Resilience4j + 3-signal OTel (`metrics`, `traces`, `logs` $\rightarrow$ Loki) + HPA vs. KEDA scaling. | [`ArielObservabilityAutoConfiguration.java`](../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) • [`loki-config.yaml`](../../deploy/observability/loki-config.yaml) |

---

### Milestone 3 — System Design Authority: Cloud-Native Blueprint (`Senior -> Staff`)
*Companion Repo Guides*: [`05-system-design-architecture-and-adrs.md`](../developer-guide/05-system-design-architecture-and-adrs.md) • [`architecture-deep-dive.md`](../architecture/architecture-deep-dive.md)

| Order | Study Reading | Core Competency Unlocked | Architectural Artifact To Trace |
| :---: | :--- | :--- | :--- |
| **3.1** | [Series 2, Part 1 — Why 80% of Microservices Become Distributed Monoliths](series-2-cloud-native-blueprint/part-01-bounded-contexts-and-monorepo-governance.md) | Strict 4-layer DAG modular monorepo vs. multi-repo drift; enforcing architectural boundaries in CI via reflection governance. | [`ArielArchitectureGovernanceTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java) |
| **3.2** | [Series 2, Part 2 — Engineering a `<15ms P99` Latency Budget](series-2-cloud-native-blueprint/part-02-latency-budgets-gateways-and-error-contracts.md) | Millisecond-by-millisecond hop budgeting, parallelizing critical-path I/O, deterministic `400`/`409`/`422`/`429`/`503` contracts. | [`data-flow-sequence.puml`](../architecture/data-flow-sequence.puml) |
| **3.3** | [Series 2, Part 3 — Practical CQRS & Polyglot Persistence](series-2-cloud-native-blueprint/part-03-practical-cqrs-and-polyglot-persistence.md) | Separating OLTP write ledgers from OLAP read projections, continuous micro-batching, and scheduled cutoff reconciliation. | [`AnalyticsQueryService.java`](../../services/ariel-query-service/src/main/java/io/ariel/query/service/AnalyticsQueryService.java) |
| **3.4** | [Series 2, Part 4 — Distributed Reliability Without 2-Phase Commit](series-2-cloud-native-blueprint/part-04-distributed-reliability-without-2pc.md) | Composing local atomic primitives (Edge Lua Idempotency + `@Version` + Mandatory Outbox + DLQ) into `RPO = 0` durability. | [`IngestionOrchestrationUseCase.java`](../../services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java) |
| **3.5** | [Series 2, Part 5 — The 5-Layer Zero-Docker Testing Pyramid](series-2-cloud-native-blueprint/part-05-five-layer-zero-docker-testing-pyramid.md) | Designing deterministic tests whether local containers are stopped *or* running; encoding ADRs and SRE playbooks. | [`06-performance-load-and-chaos-testing.md`](../developer-guide/06-performance-load-and-chaos-testing.md) |
| **3.6** | [Series 2, Part 6 — Day-2 Kubernetes Engineering](series-2-cloud-native-blueprint/part-06-day2-kubernetes-appcds-and-autoscaling.md) | Multi-AZ `topologySpreadConstraints`, `preStop` graceful draining, expand-and-contract Flyway migrations, CPU HPA vs. Lag KEDA. | [`ariel-deployments-and-hpa.yaml`](../../deploy/k8s/ariel-deployments-and-hpa.yaml) • [`ariel-keda-kafka-scaler.yaml`](../../deploy/k8s/ariel-keda-kafka-scaler.yaml) |

---

### Milestone 4 — Staff JVM Performance, Chaos & Agentic Engineering (`Staff Engineer`)
*Companion Repo Guides*: [`06-performance-load-and-chaos-testing.md`](../developer-guide/06-performance-load-and-chaos-testing.md) • [`07-high-performance-batch-processing.md`](../developer-guide/07-high-performance-batch-processing.md)

| Order | Study Reading | Core Competency Unlocked | Benchmark & Source To Trace |
| :---: | :--- | :--- | :--- |
| **4.1** | [Series 3, Part 1 — Farewell Reactive Boilerplate (`23.5k RPS` on Java 25)](series-3-java25-and-springboot4/part-01-farewell-reactive-23k-rps-java25.md) | Carrier-thread unmounting, JEP 505 `StructuredTaskScope.open(...)`, zero-copy `ScopedValue`, Jackson 3, Generational ZGC (`-XX:+UseZGC`). | [`ParallelRiskEvaluationService.java`](../../services/ariel-risk-engine/src/main/java/io/ariel/risk/service/ParallelRiskEvaluationService.java) • [`HighLoadLatencyBenchmarkTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighLoadLatencyBenchmarkTest.java) |
| **4.2** | [Series 3, Part 2 — Atomic Lua Idempotency & Near-Cache Coherence](series-3-java25-and-springboot4/part-02-atomic-lua-idempotency-and-near-cache.md) | Eliminating TOCTOU race conditions in Redis Lua, sealed pattern matching with `_`, stampede collapse under flash sales. | [`TwoTierNearCacheTest.java`](../../libs/ariel-cache-starter/src/test/java/io/ariel/cache/TwoTierNearCacheTest.java) |
| **4.3** | [Series 3, Part 3 — Zero Dual-Writes & Java 25 `Stream.gather()`](series-3-java25-and-springboot4/part-03-zero-dual-writes-outbox-and-stream-gatherers.md) | `LockModeType.PESSIMISTIC_WRITE` (`timeout=-2`), `Gatherers.windowFixed(100)`, bounded parallel polyglot sink fan-out. | [`TransactionalOutboxStarterTest.java`](../../libs/ariel-outbox-starter/src/test/java/io/ariel/outbox/TransactionalOutboxStarterTest.java) |
| **4.4** | [Series 3, Part 4 — `22,300+ Rec/Sec` Partitioned Spring Batch 6](series-3-java25-and-springboot4/part-04-spring-batch-6-virtual-threads-keyset-seek.md) | Why `OFFSET` degrades at $O(N^2)$, composite-indexed $O(1)$ Keyset Seek, Virtual Thread partitions, `ExecutionContext` checkpoints. | [`KeysetStagingItemReader.java`](../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) • [`HighVolumeBatchProcessingBenchmarkTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighVolumeBatchProcessingBenchmarkTest.java) |
| **4.5** | [Series 3, Part 5 — Surviving a 100x Flash Sale & Redis Blackout](series-3-java25-and-springboot4/part-05-chaos-engineering-flash-sales-and-resilience4j.md) | Why `SemaphoreBulkhead` beats `ThreadPoolBulkhead` on Virtual Threads; proving survival across 4 automated Chaos experiments. | [`SystemLimitsAndBackpressureTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/SystemLimitsAndBackpressureTest.java) • [`ChaosFaultInjectionResilienceTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ChaosFaultInjectionResilienceTest.java) |
| **4.6** | [Series 3, Part 6 — Agentic Engineering in Production](series-3-java25-and-springboot4/part-06-agentic-engineering-in-production.md) | Designing AI-native repositories with hierarchical `AGENTS.md`, progressive skills, `PreToolUse`/`Stop` hooks, and classfile `69.0` governance. | [`AGENTS.md`](../../AGENTS.md) • [`.agents/hooks.json`](../../.agents/hooks.json) |

---

### Milestone 5 — Principal Performance Engineering & JVM Profiling Lab (`Performance Engineer`)
*Executable Runner*: [`run-perf-engineering-lab.sh`](../../.agents/skills/resilience-and-scaling-audit/scripts/run-perf-engineering-lab.sh)

| Order | Study Reading | Core Competency Unlocked | Benchmark & Profiler Gate To Run |
| :---: | :--- | :--- | :--- |
| **5.1** | [Series 4, Part 1 — Coordinated Omission, Open-Loop k6 & HdrHistogram `P99.99`](series-4-performance-engineering-lab/part-01-coordinated-omission-open-loop-and-microbenchmarks.md) | Proving why closed-loop tests hide `45ms` tail stalls; `copyCorrectedForCoordinatedOmission`; C2 JIT-safe microbenchmarks; open-loop `k6` `ramping-arrival-rate`. | [`OpenLoopCoordinatedOmissionBenchmarkTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/OpenLoopCoordinatedOmissionBenchmarkTest.java) • [`ariel-scale-and-chaos.js`](../../tests/k6/ariel-scale-and-chaos.js) |
| **5.2** | [Series 4, Part 2 — Java 25 JFR Profiling & Flame Graphs in CI](series-4-performance-engineering-lab/part-02-java25-jfr-profiling-pinning-and-flamegraphs.md) | Programmatic `jdk.jfr.Recording` CI gates; diagnosing cold `BuiltinClassLoader` `jdk.VirtualThreadPinned` storms (`884 -> 0`); reading `StackChunk` & CPU/Allocation Flame Graphs. | [`Java25JfrAndZgcProfilingLabTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/Java25JfrAndZgcProfilingLabTest.java) |
| **5.3** | [Series 4, Part 3 — Sub-Millisecond Memory Physics: Generational ZGC & AppCDS](series-4-performance-engineering-lab/part-03-generational-zgc-heap-headroom-and-appcds.md) | Colored pointers & load barriers, preventing `jdk.ZAllocationStall` via container `MaxRAMPercentage` headroom math, `-Xlog:gc*` forensics, `<2s` AppCDS `mmap()` cold starts. | [`Dockerfile.java25-cds`](../../deploy/docker/Dockerfile.java25-cds) |
| **5.4** | [Series 4, Part 4 — Database & Wire I/O Performance Physics](series-4-performance-engineering-lab/part-04-database-wire-physics-explain-and-batching.md) | Asserting SQL `EXPLAIN` index plans (`IDX_STAGING_KEYSET_SEEK`) in CI, `10.5x` `Gatherers.windowFixed` + `reWriteBatchedInserts` wire collapse, $O(1)$ Keyset vs. $O(N^2)$ `OFFSET`. | [`DatabaseWireAndSqlPlanBenchmarkTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/DatabaseWireAndSqlPlanBenchmarkTest.java) |
| **5.5** | [Series 4, Part 5 — Queueing Theory & The Universal Scalability Law (USL)](series-4-performance-engineering-lab/part-05-queueing-theory-usl-and-saturation-knees.md) | Little's Law, Kingman's $\frac{\rho}{1-\rho}$ tail explosion, empirical USL retrograde saturation sweep ($N = 1 \rightarrow 64$), co-tuning `SemaphoreBulkhead` + HikariCP + HPA/KEDA. | [`QueueingTheoryAndUslSaturationTest.java`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/QueueingTheoryAndUslSaturationTest.java) |

---

## 3. Staff Capacity & Sizing Math Worksheet (Whiteboard Formulas)

Senior and Staff system design interviews at fintech and venture firms expect you to **justify pool sizes, shard counts, and memory budgets mathematically** rather than guessing magic numbers. Practice deriving Project Ariel's production parameters with **Little's Law ($L = \lambda \times W$)**:

### 3.1 Sizing HikariCP Connection Pools Under Virtual Threads
- **Trap**: *"Virtual Threads let one JVM handle 10,000 concurrent requests—should I set HikariCP `maximum-pool-size: 5000`?"* **Never!** PostgreSQL collapses under lock & context-switch thrashing above ~100–200 active connections per primary core set.
- **Math**:
  - Suppose one `ariel-ledger-service` pod targets **$\lambda = 4,000$ commits/sec** and each single-TX commit (`UPDATE account_balances` + `INSERT ledger_entries` + `INSERT outbox_events` on local NVMe) holds a JDBC connection for **$W = 4\text{ ms} = 0.004\text{ s}$** on average.
  - By Little's Law, average concurrent DB connections needed:
    $$L = \lambda \times W = 4,000 \times 0.004 = 16 \text{ active connections}$$
  - Adding ~50% headroom for P99 jitter yields **`hikari.maximum-pool-size = 25`** (the exact value in [`services/ariel-ledger-service/src/main/resources/application.yml`](../../services/ariel-ledger-service/src/main/resources/application.yml))!
  - Meanwhile, excess Virtual Threads wait cleanly on a **Resilience4j `SemaphoreBulkhead` (`500` permits, `10ms` max wait)**—shedding extreme overload with `HTTP 429` in microseconds instead of queueing 50,000 blocked Virtual Threads until OOM.

### 3.2 Sizing Redis 24-Hour Idempotency Memory
- **Scenario**: Platform processes **$10,000$ sustained TPS** ($864,000,000$ checkouts/day) or **$50,000,000$ daily transactions** at venture scale, caching each `TransactionReceipt` JSON for **24 hours (`TTL = 86,400s`)**.
- **Math**:
  - Key `ariel:idemp:{tenantId}:{uuid}` ($\approx 64\text{ B}$) + Receipt JSON ($\approx 280\text{ B}$) + Redis jemalloc/dict metadata ($\approx 96\text{ B}$) $\approx \mathbf{440\text{ bytes/tx}}$.
  - For $50\text{M}$ tx/day: $50 \times 10^6 \times 440\text{ B} \approx \mathbf{22\text{ GB RAM}}$ across a 3-shard Multi-AZ Redis/Valkey cluster (plus 1 replica per shard = $44\text{ GB}$ total cluster RAM).

### 3.3 Aligning Kafka Partitions With KEDA `maxReplicaCount`
- **Rule**: In Apache Kafka, **at most one consumer pod in a consumer group can read from a given partition at a time**.
- **Math**:
  - In [`ariel-keda-kafka-scaler.yaml`](../../deploy/k8s/ariel-keda-kafka-scaler.yaml), KEDA scales `ariel-stream-processor` up to **`maxReplicaCount: 64`** pods when lag exceeds `5,000` messages.
  - Therefore, the production `ariel.transactions.validated` topic **must have $\ge 64$ partitions** (typically `64` or `128`, a multiple of `64`). If you leave the topic at `12` local-dev partitions and KEDA scales to `64` pods, **`52` pods will sit 100% idle!**

### 3.4 Write Amplification & Micro-Batch Payoff (`Stream.gather`)
- Writing $20,000$ events/sec individually to ClickHouse creates $20,000$ separate MergeTree parts/sec (`Too many parts` crash!).
- Windowing with `Gatherers.windowFixed(100)` inside `ValidatedTransactionStreamProcessor` cuts ClickHouse HTTP inserts and ScyllaDB `UNLOGGED BATCH` round-trips by **$100\times$** ($20,000 \rightarrow 200$ bulk writes/sec).

---

## 4. Six Hands-On "Break-It & Prove-It" Labs

Run these 6 experiments locally (and `git checkout` your temporary sabotage afterward) to build deep operational muscle memory:

1. **Lab 1 — Prove Optimistic Locking Prevents Lost Money**:
   - Open [`AccountBalanceEntity.java`](../../services/ariel-ledger-service/src/main/java/io/ariel/ledger/domain/AccountBalanceEntity.java), temporarily comment out `@Version` on `private Long version;`, and run:
     ```bash
     ./gradlew :services:ariel-ledger-service:test --tests "*LedgerCommandServiceIntegrationTest"
     ```
   - Watch `optimisticLockingVersionPreventsLostUpdatesOnConcurrentAccountModification` fail because two concurrent payouts silently overwrite each other's balance! Restore `@Version` and re-verify.

2. **Lab 2 — Verify Zero-Dual-Write When Kafka Dies Mid-Flight**:
   - Inspect and run [`TransactionalOutboxStarterTest`](../../libs/ariel-outbox-starter/src/test/java/io/ariel/outbox/TransactionalOutboxStarterTest.java):
     ```bash
     ./gradlew :libs:ariel-outbox-starter:test
     ```
   - Trace what happens when `kafkaTemplate.send(...)` returns a failed `CompletableFuture`: `event.isPublished()` remains `false` so the next `FOR UPDATE SKIP LOCKED` poll retries automatically (`RPO = 0`).

3. **Lab 3 — Observe 20-Thread Cache Stampede Collapse Into 1 Loader Call**:
   - Run [`TwoTierNearCacheTest`](../../libs/ariel-cache-starter/src/test/java/io/ariel/cache/TwoTierNearCacheTest.java):
     ```bash
     ./gradlew :libs:ariel-cache-starter:test --tests "*TwoTierNearCacheTest"
     ```
   - Inspect how `inFlightLoads.computeIfAbsent(key, ...)` ensures 20 concurrent Virtual Threads requesting a cold key invoke the database loader **exactly once**.

4. **Lab 4 — Benchmark `50,020` Batch Rows + `20` Poison Pills Across 8 Virtual Thread Partitions**:
   - Run [`HighVolumeBatchProcessingBenchmarkTest`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighVolumeBatchProcessingBenchmarkTest.java):
     ```bash
     ./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*HighVolumeBatchProcessingBenchmarkTest" --rerun-tasks
     ```
   - Verify how `KeysetStagingItemReader` (`WHERE item_seq > ?`) sustains `~20,000+ rec/sec` while `BatchDeadLetterSkipListener` (`PROPAGATION_REQUIRES_NEW`) preserves all `20` dead-letter audit rows across chunk rollbacks.

5. **Lab 5 — Execute Full Flash-Sale Backpressure & 4 Chaos Fault-Injection Experiments**:
   - Run the complete SRE resilience & chaos benchmark script:
     ```bash
     bash .agents/skills/resilience-and-scaling-audit/scripts/run-resilience-benchmarks.sh
     ```
   - Observe: (a) noisy tenant throttled with `429` while VIP tenant hits `100/100` success, (b) `SemaphoreBulkhead` shedding overload, and (c) checkout survival during a simulated **total Redis cluster blackout**!

6. **Lab 6 — End-to-End Incident Forensics With Grafana Loki & LogQL**:
   - Boot the observability stack (`docker compose up -d loki otel-collector prometheus grafana`) and one service (`./gradlew :services:ariel-risk-engine:bootRun`).
   - Send an invalid request carrying `-H "X-Correlation-Id: staff-drill-001"`, then open `http://localhost:3000/explore` (**Loki** datasource) and run `{service_name=~"ariel-.*"} | correlationId = "staff-drill-001"` to trace the structured `VALIDATION_FAILED` record end-to-end.

7. **Lab 7 — Capture a Live `.jfr` Flight Recording, Coordinated-Omission Curve & USL Knee**:
   - Execute the 4-suite Performance Engineering Lab:
     ```bash
     bash .agents/skills/resilience-and-scaling-audit/scripts/run-perf-engineering-lab.sh
     jfr summary tests/ariel-load-and-chaos-tests/build/jfr/ariel-fastpath-java25-profile.jfr
     ```
   - Experiment: In `Java25JfrAndZgcProfilingLabTest`, comment out the 250-request warmup loop, change `withThreshold` to `Duration.ZERO`, and re-run `jfr print --events jdk.VirtualThreadPinned` to witness cold `BuiltinClassLoader` pinning firsthand!

---

## 5. Senior / Staff Design Interview Defense Checklist (12 Hard Questions)

You are ready for Senior/Staff system design rounds when you can answer all 12 questions clearly without notes:

1. **Client Timeout After Ledger Commit**: *"Pod A commits Alice's $50 in PostgreSQL (`LedgerService`), then Pod A's power cord is pulled 1ms before `IngestionService` caches the completed receipt in Redis or replies to Alice. Alice's phone retries 3 seconds later with the same `Idempotency-Key`. Walk through every exact state!"*
   - *Key insight to defend*: If `Ingestion` crashed while `__IN_PROGRESS__` lease (`60s`) is still active in Redis, retry receives `409 Conflict` (`DUPLICATE_IN_FLIGHT_REQUEST`). To handle hard Ingestion pod death after Ledger commit, `LedgerService` ALSO enforces a `PRIMARY KEY` / `UNIQUE` constraint on deterministic `transaction_id` (or `(tenant_id, idempotency_key)`), making Ledger commits idempotent even after lease expiry!
2. **At-Least-Once Outbox vs. Downstream Duplicates**: *"Does Transactional Outbox give you 'exactly-once' Kafka delivery? What happens if `OutboxRelayWorker` gets `acks=all` from Kafka and crashes 1ms before PostgreSQL commits `published = true`?"*
   - *Defense*: Outbox guarantees **at-least-once** delivery, never magic "exactly-once." When the next pod re-sends that event, downstream consumers must make sinks idempotent (ScyllaDB primary key `((tenant_id, bucket_day), occurred_at, transaction_id)` upserts cleanly; ClickHouse deduplicates via `ReplacingMergeTree` or query-time `argMax` / `FINAL`).
3. **Why Not Debezium CDC Instead of `SKIP LOCKED` Polling Outbox?**:
   - *Defense*: `FOR UPDATE SKIP LOCKED` requires zero extra infrastructure (no Kafka Connect cluster or PostgreSQL WAL slot retention bloat if Connect stalls) up to tens of thousands of events/sec. Switch to WAL-based Debezium CDC when polling IOPS on `outbox_events` competes with extreme OLTP write throughput (`>50k–100k` writes/sec on one primary).
4. **Virtual Thread Pinning & Database Exhaustion**: *"What two failures happen if a team enables `spring.threads.virtual.enabled=true` without auditing downstream calls?"*
   - *Defense*: (1) Unbounded downstream fan-out starves scarce resources (PostgreSQL connections / downstream sockets) unless gated by a **`SemaphoreBulkhead`**; (2) Long blocking native/JNI calls (note: Java 24/25 JEP 491 resolved classic `synchronized` monitor pinning!) can still monopolize carrier threads if CPU-bound work runs unthrottled.
5. **Redis Split-Brain / Failover on Idempotency Locks**: *"Redis primary accepts `SET NX PX` for an idempotency key and crashes before replicating to its replica. What is your blast radius?"*
   - *Defense*: Cache/Redis locks are an ultra-fast **first line of defense (`<1ms`)**, never the sole financial invariant—PostgreSQL unique constraints + `@Version` optimistic locking on `ariel-ledger-service` act as the authoritative ACID backstop!
6. **Near-Cache Invalidation Race**: *"Pod 1 reads stale value V1 from DB right as Pod 2 writes V2 and broadcasts Redis Pub/Sub eviction. How do you prevent Pod 1 from caching V1 forever?"*
   - *Defense*: Pair Pub/Sub invalidation with a bounded short L1 TTL (e.g., `5–30s` in Caffeine) and versioned/monotonic cache entries for strict monotonic reads.
7. **Zero-Downtime Flyway Schema Migration**: *"How do you rename `ledger_entries.region` to `geo_region` while 50 pods of v1 and 50 pods of v2 are running simultaneously in Kubernetes?"*
   - *Defense*: **Expand-and-Contract (3 deploys)**: (1) Add nullable `geo_region`, dual-write both columns in v2 + backfill in chunks; (2) Switch reads to `geo_region`; (3) Drop legacy `region` column only after zero v1 pods remain.
8. **Why `Keyset Seek` Over `OFFSET` in Spring Batch**:
   - *Defense*: `OFFSET 5000000 LIMIT 1000` forces PostgreSQL to scan and discard 5M index entries per chunk ($O(N^2)$ total job time), whereas `WHERE partition_bucket = ? AND item_seq > ? ORDER BY item_seq FETCH FIRST 1000 ROWS ONLY` seeks directly via B-Tree index in $O(\log N) \approx O(1)$ constant sub-millisecond time.
9. **Why `PROPAGATION_REQUIRES_NEW` Inside `BatchDeadLetterSkipListener`**:
   - *Defense*: When Spring Batch encounters a poison item in a chunk, it rolls back the chunk's active transaction—without `REQUIRES_NEW`, your `INSERT INTO batch_dead_letters` audit row would roll back and vanish with the bad chunk!
10. **HPA vs. KEDA Scaling Signals**: *"Why did CPU-based Kubernetes HPA fail to scale `ariel-stream-processor` during a 500,000-message Kafka backlog?"*
    - *Defense*: Stream workers are network-I/O bound waiting on ClickHouse/ScyllaDB sockets (`<15%` CPU), so CPU HPA thinks pods are idle while customer lag climbs to minutes. KEDA scales directly on **Kafka partition lag**.
11. **`ScopedValue` vs. `ThreadLocal` MDC in Child Virtual Threads**:
    - *Defense*: `ThreadLocal` is mutable, leak-prone on pooled threads, and expensive to clone across millions of short-lived Virtual Threads. Java 25 `ScopedValue` is immutable, lexically scoped (impossible to leak), and inherited by `StructuredTaskScope` child Virtual Threads in $O(1)$ zero-copy pointer sharing—which `ArielOpenTelemetryLogbackAppender` reads directly to tag centralized Loki logs!
12. **When Does Project Ariel's Architecture Break (10x / 100x Bottleneck)?**:
    - *Defense*: Single-primary PostgreSQL write IOPS on `ariel-ledger-service` is the ultimate ceiling (~`30k–60k` ACID TPS on beefy NVMe). Beyond that, **shard the Ledger + Outbox horizontally by `tenant_id` or `account_id` hash** across multiple PostgreSQL primaries (or move to deterministic partitioned log-structured ledgers like TigerBeetle / CockroachDB / Spanner).

---

## 6. Three Capstone Projects to Go Beyond This Repo

Want to turn your study of Project Ariel into a standout Senior/Staff portfolio piece? Fork the repository and implement one of these three real-world fintech extensions:

1. **Capstone A — Zero-Trust Edge AuthN/AuthZ & Automatic PII Log Masking**:
   - Add OAuth2/JWT signature verification + tenant claim enforcement (`jwt.sub / tenant_id == X-Tenant-Id`) in `ariel-edge-gateway`, and extend `ArielOpenTelemetryLogbackAppender` to automatically redact sensitive keys (`deviceFingerprint`, `authorization`, `cardPan`) before OTLP export to Grafana Loki.
2. **Capstone B — True Double-Entry Ledger Legs & Two-Phase `Authorize -> Capture / Void`**:
   - Extend `ariel-ledger-service` so every movement writes **balanced debit and credit legs** (`SUM(debit) - SUM(credit) == 0`), supporting `POST /authorize` (`available_balance` hold) followed by `POST /capture` or scheduled expiration `void` via `ariel-batch-processor`.
3. **Capstone C — Backward-Compatible Event Schema Evolution (`v1 -> v2`)**:
   - Evolve `ValidatedTransactionEvent` to `v2` (adding multi-currency FX exchange rates) with an upcaster + contract compatibility test proving a `v1` `ariel-ledger-service` publisher and `v2` `ariel-stream-processor` consumer (and vice versa) interoperate with zero downtime.

---

*Back to [`00-editorial-roadmap.md`](00-editorial-roadmap.md) • Start at [Series 0, Part 1 ->](series-0-springboot-microservices-for-beginners/part-01-from-monolith-to-microservices.md)*
