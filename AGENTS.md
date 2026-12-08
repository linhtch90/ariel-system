# AGENTS.md — Ariel Cloud-Native System

Welcome to **Project Ariel**, an enterprise-grade, ultra-low latency, high-throughput, cloud-native distributed event & transaction processing platform built on the modern Java stack.

This file serves as the root rulebook and architectural compass for all AI coding agents operating in this repository.

---

## 1. Core Technology Stack & Versions (Strict Enforcement)

- **Language**: **Java 25 LTS** (`OpenJDK 25.0.3+`, `--enable-preview` enabled via `buildSrc`)
  - Use **Virtual Threads** (`spring.threads.virtual.enabled=true`) for high-throughput I/O operations.
  - Use **Structured Concurrency** (`StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(), cf -> cf.withTimeout(...))`) for parallel fan-out/fan-in workflows.
  - Use **Scoped Values** (`ScopedValue<RequestContext>`) instead of `ThreadLocal` for propagating correlation, tenant, and idempotency contexts across virtual threads.
  - Use **Records**, **Sealed Classes/Interfaces**, **Exhaustive Pattern Matching for `switch`**, **Unnamed Variables (`_`)**, and **Stream Gatherers** (`Gatherers.windowFixed`).
  - JVM Runtime flags: **Generational ZGC** (`-XX:+UseZGC` — generational by default in Java 25) for sub-millisecond GC pauses under heavy heap pressure.
- **Framework**: **Spring Boot v4.1.2** & **Spring Batch v6.0.6** (Jakarta EE 11, Spring Framework 7.0, Jackson 3 `tools.jackson.databind.json.JsonMapper`)
  - Modular starters (`spring-boot-starter-webmvc`, `spring-boot-starter-restclient`, `spring-boot-starter-flyway`, `spring-boot-starter-batch-jdbc`, `spring-boot-starter-opentelemetry`).
  - Declarative HTTP Interfaces (`@HttpExchange`), `RestClient`, and `ClientHttpRequestInitializer` context propagation.
  - Standardized **ProblemDetails (RFC 9457)** via `GlobalProblemDetailExceptionHandler`.
- **Build Tool**: **Gradle 9.5 (Groovy DSL — `build.gradle` / `settings.gradle`)**
  - Centralized dependency management via `gradle/libs.versions.toml` and convention plugins in `buildSrc` (`ariel.java25-conventions` and `ariel.spring-boot-service`).
  - Java Toolchain explicitly set to `JavaLanguageVersion.of(25)` with `testRuntimeOnly 'org.junit.platform:junit-platform-launcher'`.

---

## 2. Cloud-Native Non-Functional Requirements & Verified SLOs

1. **High Availability (99.99%+ SLA)**:
   - Stateless compute pods deployed across multiple Availability Zones (Multi-AZ).
   - Graceful shutdown (`server.shutdown=graceful`) with Kubernetes readiness/liveness/startup probes.
   - Zero-downtime schema migrations (Flyway expand-and-contract pattern).
2. **High Performance & Ultra-Low Latency (<15ms P99 Fast Path — Benchmarked at ~21,000–23,500 RPS / ~13.6ms P99)**:
   - Two-tier near-caching: **L1 In-Memory (Caffeine, `<100µs`)** + **L2 Distributed (Redis 8 / Valkey, `<1ms`)** with single-flight `CompletableFuture` stampede protection and Redis Pub/Sub cluster invalidation (`TwoTierNearCache`, `NearCacheInvalidationSubscriber`).
3. **Durability & Resilience to Failures**:
   - **Transactional Outbox Pattern (`Propagation.MANDATORY` + `FOR UPDATE SKIP LOCKED`) + Verified Relay** (`TransactionalOutboxPublisher`, `OutboxRelayWorker`) awaiting Kafka broker ISR acknowledgments (`acks=all`) for zero dual-write bugs.
   - **Idempotency Keys** enforced at the Ingestion layer via atomic Redis Lua locks (`RedisIdempotencyService`).
   - **Micrometer-Bound Resilience4j** (`ArielResilienceProperties`) configuring `CircuitBreaker` and `SemaphoreBulkhead` (tuned for Virtual Threads), plus `StructuredTaskScope` deadline cancellation on remote calls.
   - **Dead Letter Queues (`ariel.dlq` & `ariel.batch.dlq`)** for poison-pill isolation in `ValidatedTransactionStreamProcessor` and `BatchDeadLetterSkipListener` (`PROPAGATION_REQUIRES_NEW`).
4. **Elastic Horizontal Scaling, Partitioned Batch & Massive Data Handling**:
   - **Kubernetes HPA + CronJob + KEDA** scaling API pods (`3 -> 100+`) on RPS/CPU and stream/batch worker pods (`3 -> 64`) on **Kafka Consumer Lag**, packaged with Java 25 AppCDS (`deploy/docker/Dockerfile.java25-cds`).
   - **Partitioned Batch Engine (`ariel-batch-processor`, ~22,300+ records/sec)**: Spring Batch 6 on Virtual Thread partitions with $O(1)$ Keyset Seek pagination (`KeysetStagingItemReader`) and parallel EOD settlement reconciliation.
   - **Polyglot Persistence**: PostgreSQL 17 (ACID ledger, outbox & batch), Redis 8 (L2 cache, velocity counters, Lua token buckets, Pub/Sub), ScyllaDB (`UNLOGGED BATCH` CQL telemetry), ClickHouse (`JSONEachRow` `MergeTree` OLAP), and Apache Iceberg (cold lakehouse).

---

## 3. Repository AI Customization & Documentation Map

Before executing architectural, implementation, or testing tasks, consult the specialized assets in `.agents/` and `docs/`:

- **Rules & Hierarchical Directory Scopes**:
  - [java25-springboot4-standards.md](.agents/rules/java25-springboot4-standards.md) (`always_on` Java 25, Spring Boot 4.1.2, Jackson 3 & Batch 6 standards)
  - [services/AGENTS.md](services/AGENTS.md) • [tests/AGENTS.md](tests/AGENTS.md) (directory-scoped microservice & benchmark rules)
- **Lifecycle Hooks & Cross-Agent Bridges**:
  - [hooks.json](.agents/hooks.json) ([pre-tool-guard.py](.agents/hooks/pre-tool-guard.py), [stop-diagram-sync-check.py](.agents/hooks/stop-diagram-sync-check.py))
  - [CLAUDE.md](CLAUDE.md) • [copilot-instructions.md](.github/copilot-instructions.md)
- **Skills & Executable Helpers**:
  - [scaffold-spring-service](.agents/skills/scaffold-spring-service/SKILL.md) ([scaffold-service.sh](.agents/skills/scaffold-spring-service/scripts/scaffold-service.sh))
  - [implement-caching-messaging](.agents/skills/implement-caching-messaging/SKILL.md)
  - [resilience-and-scaling-audit](.agents/skills/resilience-and-scaling-audit/SKILL.md) ([run-resilience-benchmarks.sh](.agents/skills/resilience-and-scaling-audit/scripts/run-resilience-benchmarks.sh), [run-perf-engineering-lab.sh](.agents/skills/resilience-and-scaling-audit/scripts/run-perf-engineering-lab.sh))
  - [plantuml-architecture-sync](.agents/skills/plantuml-architecture-sync/SKILL.md) ([render-diagrams.sh](.agents/skills/plantuml-architecture-sync/scripts/render-diagrams.sh))
  - [run-and-maintain-tests](.agents/skills/run-and-maintain-tests/SKILL.md) ([verify-ai-and-arch.sh](.agents/skills/run-and-maintain-tests/scripts/verify-ai-and-arch.sh))
- **Agent Personas**:
  - [cloud-architect.md](.agents/agents/cloud-architect.md)
  - [java-microservice-engineer.md](.agents/agents/java-microservice-engineer.md)
  - [data-streaming-specialist.md](.agents/agents/data-streaming-specialist.md)
  - [sre-resilience-auditor.md](.agents/agents/sre-resilience-auditor.md)
- **Prompts**:
  - [00-master-project-prompt.md](.agents/prompts/00-master-project-prompt.md)
  - [01-bootstrap-gradle-monorepo.md](.agents/prompts/01-bootstrap-gradle-monorepo.md)
  - [02-implement-core-services.md](.agents/prompts/02-implement-core-services.md)
  - [03-implement-data-and-streaming.md](.agents/prompts/03-implement-data-and-streaming.md)
  - [04-load-testing-and-chaos-engineering.md](.agents/prompts/04-load-testing-and-chaos-engineering.md)
- **Developer & Architecture Guides**:
  - [01-onboarding-and-quickstart.md](docs/developer-guide/01-onboarding-and-quickstart.md)
  - [02-business-domain-and-scenarios.md](docs/developer-guide/02-business-domain-and-scenarios.md)
  - [03-java25-springboot4-codebase-tour.md](docs/developer-guide/03-java25-springboot4-codebase-tour.md)
  - [04-extending-and-maintaining-guide.md](docs/developer-guide/04-extending-and-maintaining-guide.md)
  - [05-system-design-architecture-and-adrs.md](docs/developer-guide/05-system-design-architecture-and-adrs.md)
  - [06-performance-load-and-chaos-testing.md](docs/developer-guide/06-performance-load-and-chaos-testing.md)
  - [07-high-performance-batch-processing.md](docs/developer-guide/07-high-performance-batch-processing.md)
  - [architecture-deep-dive.md](docs/architecture/architecture-deep-dive.md)
  - [implementation_plan.md](docs/implementation_plan.md)
  - [00-editorial-roadmap.md](docs/blog-series/00-editorial-roadmap.md) (30-article DEV.to technical blog series across 5 tracks: Beginner $\rightarrow$ Staff & Performance Engineer)
  - [01-mastery-curriculum-and-staff-study-guide.md](docs/blog-series/01-mastery-curriculum-and-staff-study-guide.md) (5-milestone Junior $\rightarrow$ Staff & Performance study syllabus, USL/Little's Law math, JFR/chaos labs & design defense Q&A)
- **Open-Source Governance & CI/CD**:
  - [CONTRIBUTING.md](CONTRIBUTING.md) • [SECURITY.md](SECURITY.md) • [CHANGELOG.md](CHANGELOG.md) • [ci.yml](.github/workflows/ci.yml)
