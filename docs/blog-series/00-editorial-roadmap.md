# Project Ariel — Master DEV.to Technical Blog Series Roadmap (17 Articles)

This directory contains **17 publication-ready technical articles** organized into **3 complementary DEV.to (`dev.to`) series** showcasing [**Project Ariel**](https://github.com/linhtch90/ariel-system)—an open-source, ultra-low-latency (`<15ms P99`, `23,500+ RPS`), cloud-native financial transaction, risk, batch settlement, and telemetry platform built on **Java 25 LTS**, **Spring Boot 4.1.2**, **Spring Batch 6.0.6**, and **Gradle 9.5**.

---

## 1. Strategic Multi-Series Architecture

Each series targets a distinct developer persona and DEV.to tag cluster while cross-pollinating readers across all 17 articles:

| Publication Order | Directory | DEV.to `series:` Name | Posts | Target Audience & Primary DEV.to Tags |
| :---: | :--- | :--- | :---: | :--- |
| **Series 1** *(Anchor)* | [`series-1-anatomy-of-the-stack/`](series-1-anatomy-of-the-stack/) | `Anatomy of a Modern Fintech Stack` | **5** | Full-stack backend, data & platform engineers curious *why* each tool was chosen and *how* 10+ technologies connect (`architecture`, `database`, `kafka`, `devops`). |
| **Series 2** *(System Design)* | [`series-2-cloud-native-blueprint/`](series-2-cloud-native-blueprint/) | `Beyond CRUD Microservices: Cloud-Native Blueprint` | **6** | Polyglot backend engineers, tech leads, SREs & architects building production microservices (`microservices`, `systemdesign`, `cloudnative`, `kubernetes`). |
| **Series 3** *(JVM Performance)* | [`series-3-java25-and-springboot4/`](series-3-java25-and-springboot4/) | `23k RPS Fintech Engine on Java 25 & Spring Boot 4` | **6** | Java/Spring/JVM & AI-assisted engineers mastering Virtual Threads, `StructuredTaskScope`, `ScopedValue`, Batch 6 & Agentic Governance (`java`, `springboot`, `performance`, `ai`). |

---

## 2. Complete 17-Article Inventory & Cross-Link Matrix

### Series 1 — `Anatomy of a Modern Fintech Stack` (5 Parts)

| Part | File | Article Title | Core Components Wired Together | Companion Deep-Dives |
| :---: | :--- | :--- | :--- | :--- |
| **1** | [`part-01-build-and-runtime-backbone.md`](series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md) | **The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 `buildSrc` & AppCDS Docker** | `libs.versions.toml` $\rightarrow$ `buildSrc` $\rightarrow$ 4 Starters $\rightarrow$ 7 Services (`@HttpExchange` + Jackson 3) $\rightarrow$ AppCDS ZGC Image $\rightarrow$ GitHub Actions CI | Series 2 Part 1 • Series 3 Part 1 |
| **2** | [`part-02-sub-millisecond-edge-and-memory-layer.md`](series-1-anatomy-of-the-stack/part-02-sub-millisecond-edge-and-memory-layer.md) | **The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey (L2, Lua & Pub/Sub) Work as One** | Edge Lua Token Bucket + Ingestion Lua Idempotency + `TwoTierNearCache` Single-Flight + Redis Pub/Sub L1 Invalidation | Series 2 Part 2 • Series 3 Part 2 |
| **3** | [`part-03-durable-spine-postgres-batch-and-kafka.md`](series-1-anatomy-of-the-stack/part-03-durable-spine-postgres-batch-and-kafka.md) | **The Durable Financial Spine: Connecting PostgreSQL 17, Flyway, Spring Batch 6 & ZooKeeper-less Kafka KRaft** | Namespaced Flyway + `@Version` ACID Ledger + `SKIP LOCKED` Outbox (`acks=all`) + Partitioned Batch & `REQUIRES_NEW` DLQs | Series 2 Part 4 • Series 3 Part 3 & 4 |
| **4** | [`part-04-analytical-power-duo-clickhouse-and-scylladb.md`](series-1-anatomy-of-the-stack/part-04-analytical-power-duo-clickhouse-and-scylladb.md) | **ClickHouse *and* ScyllaDB Together: Why We Paired Columnar OLAP with Wide-Column Telemetry Behind Kafka** | Kafka Micro-Windows $\rightarrow$ ClickHouse `JSONEachRow` `MergeTree` + ScyllaDB `UNLOGGED BATCH` CQL $\rightarrow$ Near-Cached CQRS Query API | Series 2 Part 3 • Series 3 Part 3 |
| **5** | [`part-05-observability-resilience-and-keda.md`](series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md) | **Wiring the Cloud-Native Nervous System: Resilience4j, Micrometer, OpenTelemetry, Prometheus, Grafana & KEDA** | `ArielResilienceProperties` $\rightarrow$ Micrometer/OTel (`:4318`) $\rightarrow$ Prometheus (`:9090`) & Grafana (`:3000`) $\rightarrow$ K8s HPA + KEDA Lag Scaling | Series 2 Part 6 • Series 3 Part 5 |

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

### Suggested 9-Week Cadence (2 Posts / Week — Tuesday & Thursday Mornings UTC)
1. **Weeks 1–3 (Anchor the Stack)**: Publish **Series 1 (`Parts 1–5`)** + **Series 2 (`Part 1`)** so new readers grasp how all 7 services and polyglot stores fit together.
2. **Weeks 4–6 (Architectural Authority)**: Publish **Series 2 (`Parts 2–6`)** interleaved with **Series 3 (`Part 1`)**.
3. **Weeks 7–9 (Deep Performance & AI Payoff)**: Publish **Series 3 (`Parts 2–6`)**, culminating in the Agentic Engineering & Chaos posts.

### Pre-Publish Checklist on DEV.to
- [ ] Every article starts with `published: false` so you can paste or push via the [DEV Forem API](https://developers.forem.com/api/v1#tag/articles/operation/createArticle) as a private draft, preview formatting, and flip `published: true` when ready.
- [ ] All `tags` use **4 lowercase alphanumeric DEV.to tags** (no hyphens or spaces, matching Forem's tag validator).
- [ ] Architecture cover and inline images point to `https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/*.png` so they render immediately on DEV.to web and mobile feeds.
- [ ] Once earlier episodes are live on `dev.to`, optionally update the bottom **Series Navigation** links from GitHub markdown URLs to live `https://dev.to/<your-handle>/...` URLs for instant in-platform click-through.
