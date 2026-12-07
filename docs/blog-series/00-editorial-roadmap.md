# Project Ariel — Master DEV.to Technical Blog Series Roadmap (25 Articles)

This directory contains **25 publication-ready technical articles** organized into **4 complementary DEV.to (`dev.to`) series**—spanning from a **zero-to-one Beginner Track** all the way to **Staff-Engineer architecture and JVM performance**—showcasing [**Project Ariel**](https://github.com/linhtch90/ariel-system), an open-source, ultra-low-latency (`<15ms P99`, `23,500+ RPS`), cloud-native financial transaction, risk, batch settlement, and telemetry platform built on **Java 25 LTS**, **Spring Boot 4.1.2**, **Spring Batch 6.0.6**, and **Gradle 9.5**.

> **Studying to Reach Senior / Staff Engineer Level?**
> Open [**`01-mastery-curriculum-and-staff-study-guide.md`**](01-mastery-curriculum-and-staff-study-guide.md) for the **Learner's Syllabus**: diagnostic placement, Little's Law capacity-sizing math, 6 hands-on "Break-It & Prove-It" chaos labs, 12 Senior/Staff system-design defense questions, and 3 fintech capstone specs.

---

## 1. Strategic Multi-Series Architecture (Beginner $\rightarrow$ Staff Engineer)

Each series targets a distinct developer persona and DEV.to tag cluster while cross-pollinating readers across all 25 articles:

| Publication Order | Directory | DEV.to `series:` Name | Posts | Target Audience & Primary DEV.to Tags |
| :---: | :--- | :--- | :---: | :--- |
| **Series 0** *(Beginner On-Ramp)* | [`series-0-springboot-microservices-for-beginners/`](series-0-springboot-microservices-for-beginners/) | `Spring Boot Microservices from Scratch` | **8** | Beginners, students & monolith developers building their first Spring Boot microservices system (`beginners`, `springboot`, `java`, `microservices`). |
| **Series 1** *(Anchor)* | [`series-1-anatomy-of-the-stack/`](series-1-anatomy-of-the-stack/) | `Anatomy of a Modern Fintech Stack` | **5** | Full-stack backend, data & platform engineers curious *why* each tool was chosen and *how* 10+ technologies connect (`architecture`, `database`, `kafka`, `devops`). |
| **Series 2** *(System Design)* | [`series-2-cloud-native-blueprint/`](series-2-cloud-native-blueprint/) | `Beyond CRUD Microservices: Cloud-Native Blueprint` | **6** | Polyglot backend engineers, tech leads, SREs & architects building production microservices (`microservices`, `systemdesign`, `cloudnative`, `kubernetes`). |
| **Series 3** *(JVM Performance)* | [`series-3-java25-and-springboot4/`](series-3-java25-and-springboot4/) | `23k RPS Fintech Engine on Java 25 & Spring Boot 4` | **6** | Java/Spring/JVM & AI-assisted engineers mastering Virtual Threads, `StructuredTaskScope`, `ScopedValue`, Batch 6 & Agentic Governance (`java`, `springboot`, `performance`, `ai`). |

---

## 2. Complete 25-Article Inventory & Cross-Link Matrix

### Series 0 — `Spring Boot Microservices from Scratch` (8 Parts — Beginner On-Ramp)

| Part | File | Article Title | What Beginners Build & Learn | Graduates Into |
| :---: | :--- | :--- | :--- | :--- |
| **1** | [`part-01-from-monolith-to-microservices.md`](series-0-springboot-microservices-for-beginners/part-01-from-monolith-to-microservices.md) | **From Monolith to Microservices: What They Actually Are (By Tracing One $50 Payment)** | Monolith vs. microservices, splitting by business job (never DB nouns), sync HTTP vs. async Kafka events, tracing one $50 payment (`:8080` $\rightarrow$ `:8086`). | Series 2 Part 1 |
| **2** | [`part-02-your-first-springboot-microservice.md`](series-0-springboot-microservices-for-beginners/part-02-your-first-springboot-microservice.md) | **Your First Spring Boot Microservice: Controllers, Java `record` DTOs, Validation & Clean Errors** | Clean folder anatomy, `spring.threads.virtual.enabled=true`, immutable `record` DTOs + `@Valid`, and RFC 9457 `ProblemDetail` via `@RestControllerAdvice`. | Series 2 Part 2 |
| **3** | [`part-03-database-per-service-and-distributed-transactions.md`](series-0-springboot-microservices-for-beginners/part-03-database-per-service-and-distributed-transactions.md) | **Database-Per-Service & Distributed Transactions: JPA, Flyway & The Outbox Pattern Explained** | Private schemas with Flyway (`V1__init.sql`), `@Version` optimistic locking, why 2PC fails, the Dual-Write Bug, and atomic Transactional Outbox + Idempotency. | Series 2 Part 4 • Series 1 Part 3 |
| **4** | [`part-04-inter-service-http-vs-grpc-and-api-gateway.md`](series-0-springboot-microservices-for-beginners/part-04-inter-service-http-vs-grpc-and-api-gateway.md) | **How Microservices Talk: Why We Chose HTTP (`@HttpExchange`) Over gRPC, Plus API Gateways** | Honest HTTP/JSON vs. gRPC trade-offs, declarative `@HttpExchange` + `RestClient`, auto-propagating `X-Correlation-Id`, timeouts/circuit breakers, and Edge Gateway (`:8080`). | Series 1 Part 1 • Series 3 Part 1 |
| **5** | [`part-05-caching-and-kafka-stream-processing.md`](series-0-springboot-microservices-for-beginners/part-05-caching-and-kafka-stream-processing.md) | **Caching & Stream Processing for Beginners: Redis Speedups, Kafka Consumers & Dead-Letter Queues** | Kafka topics/partitions/consumer groups, `@KafkaListener` batch stream processing, poison-pill Dead-Letter Queues (`ariel.dlq`), `Gatherers.windowFixed`, and L1/L2 Redis caching. | Series 1 Part 2 & 4 • Series 3 Part 3 |
| **6** | [`part-06-batch-jobs-and-timer-handling.md`](series-0-springboot-microservices-for-beginners/part-06-batch-jobs-and-timer-handling.md) | **Batch Jobs & Timers in Microservices: Spring Batch 6, `@Scheduled` Traps & Kubernetes `CronJobs`** | Streaming vs. Batch, Spring Batch 6 chunk checkpoints & fault-tolerant skips, multi-pod timer traps, `@Scheduled` + `SKIP LOCKED` polling vs. external Kubernetes `CronJob`. | Series 3 Part 4 • Series 2 Part 3 |
| **7** | [`part-07-monitoring-setup-prometheus-otel-grafana.md`](series-0-springboot-microservices-for-beginners/part-07-monitoring-setup-prometheus-otel-grafana.md) | **Monitoring & Centralized Logging from Scratch: Prometheus, OpenTelemetry, Loki & Grafana** | Integrating Actuator, Micrometer & `ArielOpenTelemetryLogbackAppender` (`ScopedValue`/MDC logs), plus Docker Compose setup of OTel Collector, **Grafana Loki 3.2** (LogQL), Prometheus & Grafana. | Series 1 Part 5 |
| **8** | [`part-08-testing-and-running-microservices-locally.md`](series-0-springboot-microservices-for-beginners/part-08-testing-and-running-microservices-locally.md) | **Testing & Running Microservices on Your Laptop (Without Boiling the Ocean)** | Fast offline defaults, Spring Boot 4 `MockMvc` + `@MockitoBean`, H2 PostgreSQL-mode tests, full `docker compose` walkthrough, and graduation roadmap into Series 1–3. | Series 2 Part 5 |

---

### Series 1 — `Anatomy of a Modern Fintech Stack` (5 Parts)

| Part | File | Article Title | Core Components Wired Together | Companion Deep-Dives |
| :---: | :--- | :--- | :--- | :--- |
| **1** | [`part-01-build-and-runtime-backbone.md`](series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md) | **The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 `buildSrc` & AppCDS Docker** | `libs.versions.toml` $\rightarrow$ `buildSrc` $\rightarrow$ 4 Starters $\rightarrow$ 7 Services (`@HttpExchange` + Jackson 3) $\rightarrow$ AppCDS ZGC Image $\rightarrow$ GitHub Actions CI | Series 2 Part 1 • Series 3 Part 1 |
| **2** | [`part-02-sub-millisecond-edge-and-memory-layer.md`](series-1-anatomy-of-the-stack/part-02-sub-millisecond-edge-and-memory-layer.md) | **The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey (L2, Lua & Pub/Sub) Work as One** | Edge Lua Token Bucket + Ingestion Lua Idempotency + `TwoTierNearCache` Single-Flight + Redis Pub/Sub L1 Invalidation | Series 2 Part 2 • Series 3 Part 2 |
| **3** | [`part-03-durable-spine-postgres-batch-and-kafka.md`](series-1-anatomy-of-the-stack/part-03-durable-spine-postgres-batch-and-kafka.md) | **The Durable Financial Spine: Connecting PostgreSQL 17, Flyway, Spring Batch 6 & ZooKeeper-less Kafka KRaft** | Namespaced Flyway + `@Version` ACID Ledger + `SKIP LOCKED` Outbox (`acks=all`) + Partitioned Batch & `REQUIRES_NEW` DLQs | Series 2 Part 4 • Series 3 Part 3 & 4 |
| **4** | [`part-04-analytical-power-duo-clickhouse-and-scylladb.md`](series-1-anatomy-of-the-stack/part-04-analytical-power-duo-clickhouse-and-scylladb.md) | **ClickHouse *and* ScyllaDB Together: Why We Paired Columnar OLAP with Wide-Column Telemetry Behind Kafka** | Kafka Micro-Windows $\rightarrow$ ClickHouse `JSONEachRow` `MergeTree` + ScyllaDB `UNLOGGED BATCH` CQL $\rightarrow$ Near-Cached CQRS Query API | Series 2 Part 3 • Series 3 Part 3 |
| **5** | [`part-05-observability-resilience-and-keda.md`](series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md) | **Wiring the Cloud-Native Nervous System: Resilience4j, Micrometer, OpenTelemetry, Loki, Prometheus, Grafana & KEDA** | `ArielResilienceProperties` + `ArielOpenTelemetryLogbackAppender` $\rightarrow$ OTel (`:4318`) $\rightarrow$ Loki (`:3100`), Prometheus (`:9090`) & Grafana (`:3000`) $\rightarrow$ K8s HPA + KEDA | Series 2 Part 6 • Series 3 Part 5 |

---

### Series 2 — `Beyond CRUD Microservices: Cloud-Native Blueprint` (6 Parts)

| Part | File | Article Title | Core Architectural Pillar | Companion Deep-Dives |
| :---: | :--- | :--- | :--- | :--- |
| **1** | [`part-01-bounded-contexts-and-monorepo-governance.md`](series-2-cloud-native-blueprint/part-01-bounded-contexts-and-monorepo-governance.md) | **Why 80% of Microservices Become Distributed Monoliths (And How to Enforce Clean Boundaries in Code)** | 7 Bounded Contexts, Modular Monorepo vs Multi-Repo, Contract-First Starters, Automated Architecture Governance | Series 1 Part 1 • Series 3 Part 6 |
| **2** | [`part-02-latency-budgets-gateways-and-error-contracts.md`](series-2-cloud-native-blueprint/part-02-latency-budgets-gateways-and-error-contracts.md) | **Engineering a `<15ms P99` Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts** | Millisecond Budget Allocation, Correlation/Tenant Context Propagation, Deadlines, Standardized `ProblemDetail` (`409`/`422`/`429`/`503`) | Series 1 Part 2 • Series 3 Part 1 |
| **3** | [`part-03-practical-cqrs-and-polyglot-persistence.md`](series-2-cloud-native-blueprint/part-03-practical-cqrs-and-polyglot-persistence.md) | **Practical CQRS & Polyglot Persistence: Separating OLTP Ledgers, OLAP Analytics, Streaming & Cutoff Batch** | Write vs Read Plane Separation, Polyglot Storage Matrix, Streaming + Micro-Batching + Scheduled EOD Settlement | Series 1 Part 4 • Series 3 Part 4 |
| **4** | [`part-04-distributed-reliability-without-2pc.md`](series-2-cloud-native-blueprint/part-04-distributed-reliability-without-2pc.md) | **Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Transactional Outbox & DLQs** | 4 Financial Invariants, Edge Deduplication, `@Version` Concurrency, Zero-Dual-Write Outbox, Poison-Pill Quarantine | Series 1 Part 3 • Series 3 Part 2 & 3 |
| **5** | [`part-05-five-layer-zero-docker-testing-pyramid.md`](series-2-cloud-native-blueprint/part-05-five-layer-zero-docker-testing-pyramid.md) | **How Elite Teams Test Microservices: Running 7 Services, Load & Chaos Suites Locally with Zero Docker** | 5-Layer Testing Pyramid, Offline + Live-Container Determinism, ADRs & Production Incident Playbooks | Series 1 Part 1 • Series 3 Part 5 |
| **6** | [`part-06-day2-kubernetes-appcds-and-autoscaling.md`](series-2-cloud-native-blueprint/part-06-day2-kubernetes-appcds-and-autoscaling.md) | **Day-2 Kubernetes Engineering: Fast-Boot Containers, Multi-AZ Probes, Zero-Downtime Flyway & HPA vs. KEDA** | Multi-AZ Topology Spread, Graceful Draining, Expand/Contract Schema Migrations, CPU/RPS HPA vs Kafka-Lag KEDA | Series 1 Part 5 • Series 3 Part 5 |

---

### Series 3 — `23k RPS Fintech Engine on Java 25 & Spring Boot 4` (6 Parts)

| Part | File | Article Title | Core Java 25 / Spring Boot 4 Deep-Dive | Companion Deep-Dives |
| :---: | :--- | :--- | :--- | :--- |
| **1** | [`part-01-farewell-reactive-23k-rps-java25.md`](series-3-java25-and-springboot4/part-01-farewell-reactive-23k-rps-java25.md) | **Farewell Reactive Boilerplate: Hitting 23,500 RPS & 13.6ms P99 with Java 25 & Spring Boot 4.1** | Virtual Threads, JEP 505 `StructuredTaskScope.open(...)`, `ScopedValue`, Jackson 3 `JsonMapper`, Generational ZGC | Series 1 Part 1 • Series 2 Part 2 |
| **2** | [`part-02-atomic-lua-idempotency-and-near-cache.md`](series-3-java25-and-springboot4/part-02-atomic-lua-idempotency-and-near-cache.md) | **Never Double-Charge a Customer: Atomic Redis Lua Idempotency, Sealed Types & Two-Tier Near-Caching** | Lua `SET NX PX` Barrier, Exhaustive `switch` with `_`, `CompletableFuture` Single-Flight, Virtual-Thread Pub/Sub Eviction | Series 1 Part 2 • Series 2 Part 4 |
| **3** | [`part-03-zero-dual-writes-outbox-and-stream-gatherers.md`](series-3-java25-and-springboot4/part-03-zero-dual-writes-outbox-and-stream-gatherers.md) | **Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()` to ClickHouse & ScyllaDB** | `Propagation.MANDATORY`, `PESSIMISTIC_WRITE` (`timeout=-2`), `Gatherers.windowFixed(100)`, Parallel Polyglot Sinks | Series 1 Part 3 & 4 • Series 2 Part 4 |
| **4** | [`part-04-spring-batch-6-virtual-threads-keyset-seek.md`](series-3-java25-and-springboot4/part-04-spring-batch-6-virtual-threads-keyset-seek.md) | **22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 on Virtual Threads + $O(1)$ Keyset Seek** | Spring Batch 6 `infrastructure.*`, `BucketRangePartitioner`, Checkpointed Keyset Seek, `REQUIRES_NEW` Dead-Letter Listener | Series 1 Part 3 • Series 2 Part 3 |
| **5** | [`part-05-chaos-engineering-flash-sales-and-resilience4j.md`](series-3-java25-and-springboot4/part-05-chaos-engineering-flash-sales-and-resilience4j.md) | **Surviving a 100x Flash Sale & Total Redis Blackout: Chaos Engineering with Java 25 & Resilience4j** | `SemaphoreBulkhead` vs `ThreadPoolBulkhead`, 10k-Request VT Benchmark, Noisy-Neighbor `429` Test, 4 Automated Chaos Experiments | Series 1 Part 5 • Series 2 Part 5 & 6 |
| **6** | [`part-06-agentic-engineering-in-production.md`](series-3-java25-and-springboot4/part-06-agentic-engineering-in-production.md) | **Agentic Engineering in Production: Building an AI-Native Java 25 Monorepo with `AGENTS.md`, Skills & Hooks** | Hierarchical `AGENTS.md`, `always_on` Rules, Progressive Skills, `PreToolUse`/`Stop` Hooks, Classfile `69.0` Reflection Governance | Series 2 Part 1 & 5 |

---

## 3. Recommended Publishing Cadence & DEV.to Checklist

### Suggested 13-Week Cadence (2 Posts / Week — Tuesday & Thursday Mornings UTC)
1. **Weeks 1–4 (Top-of-Funnel Beginner Audience)**: Publish **Series 0 (`Parts 1–8`)** using DEV.to's high-traffic `#beginners`, `#springboot`, and `#java` tags—or interleave 1 beginner post on Tuesdays and 1 advanced Series 1–3 post on Thursdays so both junior and senior readers follow along weekly!
2. **Weeks 5–7 (Anchor the Full Production Stack)**: Publish **Series 1 (`Parts 1–5`)** + **Series 2 (`Part 1`)** so readers see how all 7 services and polyglot stores connect in depth.
3. **Weeks 8–10 (Architectural Authority)**: Publish **Series 2 (`Parts 2–6`)** interleaved with **Series 3 (`Part 1`)**.
4. **Weeks 11–13 (Deep Performance & AI Payoff)**: Publish **Series 3 (`Parts 2–6`)**, culminating in the Chaos Engineering & Agentic Engineering posts.

### Pre-Publish Checklist on DEV.to
- [ ] Every article starts with `published: false` so you can paste or push via the [DEV Forem API](https://developers.forem.com/api/v1#tag/articles/operation/createArticle) as a private draft, preview formatting, and flip `published: true` when ready.
- [ ] All `tags` use **4 lowercase alphanumeric DEV.to tags** (no hyphens or spaces, matching Forem's tag validator).
- [ ] Architecture cover and inline images point to `https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/*.png` so they render immediately on DEV.to web and mobile feeds.
- [ ] Once earlier episodes are live on `dev.to`, optionally update the bottom **Series Navigation** links from GitHub markdown URLs to live `https://dev.to/<your-handle>/...` URLs for instant in-platform click-through.
