<div align="center">

# Project Ariel

### Cloud-Native Real-Time Financial Transaction, Risk Intelligence, High-Speed Batch & Petabyte Telemetry Platform

[![CI Build & Benchmarks](https://github.com/linhtch90/ariel-system/actions/workflows/ci.yml/badge.svg)](https://github.com/linhtch90/ariel-system/actions/workflows/ci.yml)
[![Java 25 LTS](https://img.shields.io/badge/Java-25%20LTS-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/25/)
[![Spring Boot 4.1.2](https://img.shields.io/badge/Spring%20Boot-4.1.2-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Spring Batch 6.0.6](https://img.shields.io/badge/Spring%20Batch-6.0.6-6DB33F?logo=spring&logoColor=white)](services/ariel-batch-processor)
[![Gradle 9.5](https://img.shields.io/badge/Gradle-9.5%20Groovy-02303A?logo=gradle&logoColor=white)](https://gradle.org/)
[![Apache Kafka 3.9](https://img.shields.io/badge/Kafka-KRaft%203.9-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-2563EB.svg)](LICENSE)

[**Overview**](#1-what-is-project-ariel) •
[**Benchmarks**](#2-verified-performance--chaos-benchmarks) •
[**Architecture**](#3-system-architecture-diagrams) •
[**Modules & APIs**](#4-monorepo-modules--rest-api-reference) •
[**Streaming vs. Batch**](#5-hybrid-data-architecture-streaming--micro-batching--partitioned-batch) •
[**Quick Start**](#6-quick-start-build-run--observe-in-5-minutes) •
[**Docs Hub**](#7-developer--architecture-documentation-hub) •
[**Contributing**](CONTRIBUTING.md)

</div>

---

## At-a-Glance Engineering Matrix

**Project Ariel** is a production-grade open-source reference architecture built on **Java 25 LTS**, **Spring Boot v4.1.2**, **Spring Batch 6.0.6**, and **Gradle 9.5 (Groovy DSL)**. It demonstrates how modern JVM concurrency primitives and cloud-native distributed systems patterns combine to deliver **sub-15ms P99 latency**, **20,000+ RPS throughput**, and **zero data loss (`RPO = 0`)**:

| Cloud-Native Pillar | Verified Target / Metric | Core Architectural Pattern | Reference Implementation |
| :--- | :--- | :--- | :--- |
| **Ultra-Low Latency** | **`< 15ms` P99** (Fast Path)<br>**`< 2ms` P99** (Replay) | **Two-Tier Near-Cache** (`L1 Caffeine <100µs` + `L2 Redis 8 <1ms`) + Single-Flight Coalescing + Redis Pub/Sub L1 Invalidation | [`TwoTierNearCache.java`](libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java)<br>[`NearCacheInvalidationSubscriber.java`](libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java) |
| **Structured Concurrency** | **`< 5ms` Risk Decision** | **Java 25 Virtual Threads**, **`StructuredTaskScope.open(...)`** (parallel fan-out with deadline cancellation), and **`ScopedValue`** context inheritance | [`ParallelRiskEvaluationService.java`](services/ariel-risk-engine/src/main/java/io/ariel/risk/service/ParallelRiskEvaluationService.java)<br>[`RequestContextHolder.java`](libs/ariel-common-domain/src/main/java/io/ariel/common/context/RequestContextHolder.java) |
| **Zero Double-Charge** | **100% Idempotent** | Atomic **Redis Lua `SET NX PX` Idempotency Barrier** at the Ingestion edge with 24-hour receipt replay | [`RedisIdempotencyService.java`](libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java) |
| **Zero Data Loss (`RPO=0`)** | **Zero Dual-Write Bugs** | **Transactional Outbox** (`Propagation.MANDATORY` + `FOR UPDATE SKIP LOCKED`) + `@Version` Optimistic Locking + Verified Kafka `acks=all` Relay | [`TransactionalOutboxPublisher.java`](libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java)<br>[`OutboxRelayWorker.java`](libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java) |
| **Polyglot Event Streaming** | **Millions of Events/sec** | **Java 25 Stream Gatherers (`Gatherers.windowFixed(100)`)** + **ClickHouse `JSONEachRow` `MergeTree`** & **ScyllaDB `UNLOGGED BATCH` CQL** + **`ariel.dlq`** | [`ValidatedTransactionStreamProcessor.java`](services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java)<br>[`ClickHouseHttpSinkClient.java`](services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java) |
| **Partitioned Batch Engine** | **`~22,300+` records/sec**<br>(8 VT Partitions) | **Spring Batch 6 + Virtual Thread Partitions** + **$O(1)$ Keyset Seek Pagination** (`ExecutionContext` checkpoints) + EOD Settlement & `REQUIRES_NEW` **`ariel.batch.dlq`** | [`ArielBatchJobsConfig.java`](services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java)<br>[`KeysetStagingItemReader.java`](services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) |
| **Fault Resilience & Scale** | **`99.99%+` Availability**<br>**`3 -> 100+` Pods** | Micrometer-bound **Resilience4j** (`ArielResilienceProperties`, `SemaphoreBulkhead`, `CircuitBreaker`), **Redis Lua Token Bucket**, **K8s HPA + KEDA + AppCDS** | [`ArielObservabilityAutoConfiguration.java`](libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java)<br>[`RedisTokenBucketRateLimiter.java`](services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java) |

---

## Table of Contents

- [1. What Is Project Ariel?](#1-what-is-project-ariel)
- [2. Verified Performance & Chaos Benchmarks](#2-verified-performance--chaos-benchmarks)
- [3. System Architecture Diagrams](#3-system-architecture-diagrams)
- [4. Monorepo Modules & REST API Reference](#4-monorepo-modules--rest-api-reference)
- [5. Hybrid Data Architecture: Streaming + Micro-Batching + Partitioned Batch](#5-hybrid-data-architecture-streaming--micro-batching--partitioned-batch)
- [6. Quick Start: Build, Run & Observe in 5 Minutes](#6-quick-start-build-run--observe-in-5-minutes)
- [7. Developer & Architecture Documentation Hub](#7-developer--architecture-documentation-hub)
- [8. Repository Structure](#8-repository-structure)
- [9. Contributing, Security & License](#9-contributing-security--license)

---

## 1. What Is Project Ariel?

**Project Ariel** models the core transaction processing, real-time fraud decisioning, financial settlement, and petabyte-scale analytical engine behind modern fintech and digital commerce platforms (such as **Stripe**, **Adyen**, or **Uber/Grab's payment & risk backbone**).

At global scale—including sudden **100x flash-sale traffic surges**—the platform solves three competing workloads without compromise:

1. **Synchronous Checkout Fast Path (`< 15ms P99`)**:
   - Enforces per-tenant **atomic Lua token-bucket rate limits** at the Edge Gateway.
   - Guarantees **strict idempotency** (`Idempotency-Key`) so mobile retries over flaky networks never double-charge an account.
   - Executes **3 fraud & compliance checks concurrently in `< 5ms`** (Account Velocity, Tenant Rule Graphs, and Anomaly Heuristics) via Java 25 `StructuredTaskScope` before touching any balance.
   - Commits the balance update (`@Version`), immutable ledger entry, and `OutboxEventEntity` in a **single PostgreSQL 17 ACID transaction**.
2. **Asynchronous Real-Time Event Streaming (Sub-Second Freshness)**:
   - Streams committed ledger events via `FOR UPDATE SKIP LOCKED` Outbox Relay (`acks=all`) into **Apache Kafka (KRaft)**, micro-batches them via Java 25 `Gatherers.windowFixed(100)`, and fans out parallel bulk writes to **ScyllaDB**, **ClickHouse**, and **Redis Pub/Sub**.
3. **High-Throughput Partitioned Batch & Cutoff Settlement (`22,000+ records/sec`)**:
   - Processes multi-million-row partner payout files, deterministic `00:15 UTC` End-of-Day (EOD) tenant settlement reconciliations, and outbox archival via **Spring Batch 6** on Virtual Thread partitions using $O(1)$ Keyset Seek pagination.

---

## 2. Verified Performance & Chaos Benchmarks

Every benchmark and chaos experiment is codified as an automated JUnit 5 suite in [`tests:ariel-load-and-chaos-tests`](tests/ariel-load-and-chaos-tests) and runs automatically in CI:

| Benchmark / Chaos Suite | Workload Profile | Measured Result (OpenJDK 25 + ZGC) | Reproduce Locally |
| :--- | :--- | :--- | :--- |
| **[`HighLoadLatencyBenchmarkTest`](tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighLoadLatencyBenchmarkTest.java)** | `10,000` concurrent transactions across `64` Virtual Thread VUs through Rate Limiter $\rightarrow$ Idempotency $\rightarrow$ 3-way Risk $\rightarrow$ Ledger | **`21,186 – 23,500+ req/sec`**<br>`P50: ~0.6ms` • `P95: ~7.8ms` • `P99: ~13.6ms` | `./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*HighLoadLatencyBenchmarkTest" --rerun-tasks` |
| **[`HighVolumeBatchProcessingBenchmarkTest`](tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighVolumeBatchProcessingBenchmarkTest.java)** | `50,000` valid items + `20` poison pills across `8` Virtual Thread partitions + 5-tenant EOD settlement reconciliation | **`22,311 records/sec`** (`2.24s` total)<br>EOD Reconciliation: **`139ms`** (`100%` DLQ isolation) | `./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*HighVolumeBatchProcessingBenchmarkTest" --rerun-tasks` |
| **[`SystemLimitsAndBackpressureTest`](tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/SystemLimitsAndBackpressureTest.java)** | Multi-tenant noisy-neighbor flood + downstream `SemaphoreBulkhead` concurrency saturation | **`0%` VIP packet loss** during noisy tenant `HTTP 429` throttling; instant bulkhead load shedding | `./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*SystemLimitsAndBackpressureTest" --rerun-tasks` |
| **[`ChaosFaultInjectionResilienceTest`](tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ChaosFaultInjectionResilienceTest.java)** | (1) Risk Engine outage, (2) `400ms` dependency hang vs `25ms` deadline, (3) Total Redis blackout, (4) `5,000`-event poison-pill flood | CircuitBreaker trips `OPEN`; `StructuredTaskScope` cancels hang in `~28ms`; zero-downtime L1 fallback; `25/25` poison pills isolated to `ariel.dlq` | `./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*ChaosFaultInjectionResilienceTest" --rerun-tasks` |

---

## 3. System Architecture Diagrams

All diagrams are maintained as version-controlled PlantUML source in [`docs/architecture/`](docs/architecture/) alongside rendered `.svg` and `.png` artifacts:

### 3.1 Cloud-Native 6-Tier System Architecture
> *Source: [`system-architecture.puml`](docs/architecture/system-architecture.puml) | Rendered: [`SVG`](docs/architecture/system-architecture.svg) • [`PNG`](docs/architecture/system-architecture.png)*

![Project Ariel System Architecture](docs/architecture/system-architecture.svg)

---

### 3.2 End-to-End Fast Path (`<15ms P99`), Durable Streaming & Partitioned Batch Sequence
> *Source: [`data-flow-sequence.puml`](docs/architecture/data-flow-sequence.puml) | Rendered: [`SVG`](docs/architecture/data-flow-sequence.svg) • [`PNG`](docs/architecture/data-flow-sequence.png)*

![Project Ariel Data Flow Sequence](docs/architecture/data-flow-sequence.svg)

---

### 3.3 Elastic Horizontal Scaling (HPA + KEDA), Resilience4j & Multi-AZ HA Topology
> *Source: [`scaling-resilience-topology.puml`](docs/architecture/scaling-resilience-topology.puml) | Rendered: [`SVG`](docs/architecture/scaling-resilience-topology.svg) • [`PNG`](docs/architecture/scaling-resilience-topology.png)*

![Project Ariel Scaling & Resilience Topology](docs/architecture/scaling-resilience-topology.svg)

---

## 4. Monorepo Modules & REST API Reference

### 4.1 The 7 Cloud-Native Microservices (`services/*`)

| Microservice | Port | Domain Role | Key Technical Highlights |
| :--- | :---: | :--- | :--- |
| **[`ariel-edge-gateway`](services/ariel-edge-gateway)** | `8080` | **Perimeter Gateway & Traffic Shield** | Per-tenant **atomic Redis Lua token-bucket rate limiter** (`X-RateLimit-Remaining`, `HTTP 429`), `ScopedValue` correlation binding, and Micrometer-monitored circuit-broken `@HttpExchange` routing. |
| **[`ariel-ingestion-service`](services/ariel-ingestion-service)** | `8081` | **Fast-Path Command Coordinator** | Enforces **`Idempotency-Key` deduplication** (`<1ms`), orchestrates `Risk Engine -> Ledger` over **Java 25 Virtual Threads**, and uses exhaustive pattern matching over `sealed interface RiskDecision`. |
| **[`ariel-risk-engine`](services/ariel-risk-engine)** | `8082` | **Sub-5ms Fraud & Rule Engine** | Uses **Java 25 `StructuredTaskScope.open(...)`** to run 3 parallel checks (`Redis velocity`, `Caffeine L1 rules`, `anomaly heuristics`) with automatic deadline cancellation. |
| **[`ariel-ledger-service`](services/ariel-ledger-service)** | `8083` | **ACID Financial System of Record** | Updates `account_balances` (`@Version` optimistic locking), appends immutable `ledger_entries` in **PostgreSQL 17** (Flyway), and relays `SKIP LOCKED` Outbox events with verified Kafka `acks=all`. |
| **[`ariel-stream-processor`](services/ariel-stream-processor)** | `8084` | **Polyglot Stream Router** | Consumes from **Apache Kafka**, windows batches via **`Stream.gather(Gatherers.windowFixed(100))`**, writes in parallel to **ClickHouse** (`JSONEachRow`) & **ScyllaDB** (`UNLOGGED BATCH`), broadcasts Redis Pub/Sub invalidations, and quarantines poison pills to **`ariel.dlq`**. |
| **[`ariel-query-service`](services/ariel-query-service)** | `8085` | **CQRS Analytics & Telemetry API** | Serves sub-second tenant revenue/risk KPIs from **ClickHouse `MergeTree`** and daily time-series partitions from **ScyllaDB**, fronted by `TwoTierNearCache`. |
| **[`ariel-batch-processor`](services/ariel-batch-processor)** | `8086` | **Partitioned Batch & Settlement Engine** | Executes **Spring Batch 6** jobs across **Java 25 Virtual Thread Partitions** with **$O(1)$ Keyset Seek Pagination**, `ExecutionContext` checkpoints, EOD reconciliation, and `REQUIRES_NEW` **`ariel.batch.dlq`** isolation. |

### 4.2 The 4 Shared Platform Starters (`libs/*`) & Verification Suite (`tests/*`)

| Module | Responsibility |
| :--- | :--- |
| **[`libs:ariel-common-domain`](libs/ariel-common-domain)** | Pure Java 25 `record` contracts (`TransactionCommand`, `TransactionReceipt`, `ValidatedTransactionEvent`, `AnalyticsSummaryDto`, `BatchJobLaunchRequest`), `sealed interface RiskDecision`, and `ScopedValue<RequestContext>`. |
| **[`libs:ariel-observability-starter`](libs/ariel-observability-starter)** | Auto-configured `ScopedValueCorrelationFilter`, outbound `RestClient` header propagation, RFC 9457 `GlobalProblemDetailExceptionHandler`, and Micrometer-bound `CircuitBreakerRegistry` / `BulkheadRegistry` (`ArielResilienceProperties`). |
| **[`libs:ariel-cache-starter`](libs/ariel-cache-starter)** | `TwoTierNearCache` (**L1 Caffeine** + **L2 Redis 8** + single-flight stampede protection), `NearCacheInvalidationSubscriber` (Redis Pub/Sub), and atomic Lua `RedisIdempotencyService`. |
| **[`libs:ariel-outbox-starter`](libs/ariel-outbox-starter)** | `OutboxEventEntity`, `TransactionalOutboxPublisher` (`Propagation.MANDATORY`), and `OutboxRelayWorker` (`FOR UPDATE SKIP LOCKED` + broker ack verification). |
| **[`tests:ariel-load-and-chaos-tests`](tests/ariel-load-and-chaos-tests)** | `ArielArchitectureGovernanceTest`, 10k-request Virtual Thread benchmark, 50k-record Batch benchmark, bulkhead/rate-limit saturation tests, and 4 Chaos fault-injection experiments. |

### 4.3 Core REST API Quick Reference

| Method & Endpoint | Service | Status Codes | Description |
| :--- | :--- | :---: | :--- |
| `POST /api/v1/transactions` | Edge Gateway (`:8080`) $\rightarrow$ Ingestion (`:8081`) | `202` / `200` / `409` / `422` / `429` | Submit a financial transaction (`202` new commit, `200` idempotent replay, `409` duplicate in-flight, `422` risk rejected, `429` rate-limited). |
| `GET /api/v1/analytics/tenants/{tenantId}/summary` | Edge Gateway (`:8080`) $\rightarrow$ Query (`:8085`) | `200` | Real-time ClickHouse OLAP summary (`totalTransactions`, `totalVolume`, `averageRiskScore`, `p99RiskScore`, `highRiskCount`). |
| `GET /api/v1/analytics/tenants/{tenantId}/telemetry` | Query Service (`:8085`) | `200` | ScyllaDB daily time-series event trail (`?bucketDay=YYYY-MM-DD&limit=100`). |
| `POST /api/v1/risk/evaluate` | Risk Engine (`:8082`) | `200` | Internal parallel 3-factor fraud & compliance evaluation (`Approved` / `ManualReviewRequired` / `Rejected`). |
| `POST /api/v1/ledger/entries` | Ledger Service (`:8083`) | `201` | Internal ACID balance update + immutable ledger entry + mandatory Outbox event staging. |
| `POST /api/v1/batch/jobs/launch` | Edge Gateway (`:8080`) $\rightarrow$ Batch (`:8086`) | `200` | Launch `bulkTransactionIngestionJob`, `dailySettlementReconciliationJob`, or `outboxHousekeepingJob`. |
| `GET /api/v1/batch/executions/{executionId}` | Batch Processor (`:8086`) | `200` / `404` | Inspect partitioned Spring Batch job status, read/write/skip counts, and duration. |
| `GET /api/v1/batch/settlements/{settlementDate}` | Batch Processor (`:8086`) | `200` | Retrieve reconciled End-of-Day (EOD) settlement statements across tenants. |

---

## 5. Hybrid Data Architecture: Streaming + Micro-Batching + Partitioned Batch

Project Ariel demonstrates how **Real-Time Streaming** and **High-Performance Batch Processing** complement each other in modern financial platforms:

| Architectural Dimension | Continuous Streaming + Micro-Batching (`ariel-stream-processor`) | Partitioned Spring Batch 6 Engine (`ariel-batch-processor`) |
| :--- | :--- | :--- |
| **Primary Use Cases** | Sub-second fraud velocity updates, live ClickHouse dashboards, ScyllaDB audit trails, and L1/L2 cache invalidation. | Multi-million-row partner payout files, deterministic `00:15 UTC` EOD accounting cutoffs, and aged Outbox table pruning. |
| **Ingestion & Paging Model** | Continuous Kafka KRaft consumer groups + `Stream.gather(Gatherers.windowFixed(100))` in-memory micro-windows. | Bounded staging buckets + **$O(1)$ Keyset Seek Pagination** (`WHERE item_seq > :lastSeenSeq`) with `ExecutionContext` checkpoints. |
| **Failure & Poison-Pill Recovery** | Partition offset tracking + immediate quarantine to `ariel.dlq`. | Chunk-level rollback + `PROPAGATION_REQUIRES_NEW` audit row in `batch_dead_letters` + `ariel.batch.dlq` + exact-checkpoint job restart. |
| **Autoscaling Mechanism** | **KEDA** scales pods (`3 -> 64`) on live Kafka consumer lag. | **Kubernetes CronJob** (`00:15 UTC`) + **KEDA** partition scaling across Virtual Threads. |

---

## 6. Quick Start: Build, Run & Observe in 5 Minutes

### 6.1 Prerequisites
- **Java 25 LTS** (`java -version` $\rightarrow$ OpenJDK / Temurin `25.0.3+`)
- **Docker & Docker Compose** *(Optional — unit, integration, and benchmark suites run with zero external containers)*

### 6.2 Build & Verify All 12 Modules (Zero Docker Required)
```bash
./gradlew clean build
```

### 6.3 Start Full Polyglot + Observability Stack (Docker Compose)
```bash
# 1. Start PostgreSQL 17, Valkey/Redis 8, Kafka (KRaft), ScyllaDB, ClickHouse, Loki (:3100), OTel Collector (:4318), Prometheus (:9090), and Grafana (:3000):
docker compose up -d

# 2. Boot the microservices (in separate terminals or via your IDE):
./gradlew :services:ariel-risk-engine:bootRun
./gradlew :services:ariel-ledger-service:bootRun
./gradlew :services:ariel-ingestion-service:bootRun
./gradlew :services:ariel-stream-processor:bootRun
./gradlew :services:ariel-query-service:bootRun
./gradlew :services:ariel-batch-processor:bootRun
./gradlew :services:ariel-edge-gateway:bootRun

# 3. Verify end-to-end fast path & idempotent replay:
./tests/load-test.sh
```

- **Prometheus UI**: `http://localhost:9090` (scrapes Micrometer, ZGC, and Resilience4j metrics across `:8080`–`:8086`)
- **Grafana Loki API**: `http://localhost:3100` (ingests centralized OTLP structured logs with `correlationId`, `tenantId`, and `errorCode` metadata)
- **Grafana UI (Metrics & Log Explorer)**: `http://localhost:3000` (pre-provisioned **Prometheus** and **Loki** datasources; open `/explore` to search logs across all 7 services via LogQL)
- **Build Production Java 25 AppCDS Container Image**:
  ```bash
  docker build -f deploy/docker/Dockerfile.java25-cds --build-arg SERVICE_NAME=ariel-edge-gateway -t ariel-edge-gateway:latest .
  ```

### 6.4 Sample Checkout & Idempotent Replay

```bash
curl -i -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: tenant-acme" \
  -H "Idempotency-Key: checkout-2026-0001" \
  -d '{
    "accountId": "acc-customer-101",
    "counterpartyId": "merchant-store-99",
    "amount": 149.99,
    "currency": "USD",
    "region": "US-EAST",
    "deviceFingerprint": "ios-device-verified-01",
    "metadata": { "orderId": "ORD-9981" }
  }'
```

**Response (`HTTP 202 Accepted` on initial commit; `HTTP 200 OK` with `"idempotentReplay": true` in `<1ms` on retry)**:
```json
{
  "transactionId": "c4b1e8f0-9a12-4d3b-8e21-7a91bc0219ab",
  "correlationId": "8f19d02a-4c11-4b90-9d1a-3b7e2f8a1029",
  "tenantId": "tenant-acme",
  "accountId": "acc-customer-101",
  "amount": 149.99,
  "currency": "USD",
  "status": "APPROVED_AND_COMMITTED",
  "riskScore": 0.0415,
  "idempotentReplay": false,
  "processingMillis": 6,
  "processedAt": "2026-12-06T12:00:00.123Z"
}
```

---

## 7. Developer & Architecture Documentation Hub

Our documentation in [`docs/`](docs/) is structured as a progressive **Junior-to-Staff Engineering Path**:

| Document | Audience | Topics Covered |
| :--- | :--- | :--- |
| **[01 — Onboarding & Quick-Start Guide](docs/developer-guide/01-onboarding-and-quickstart.md)** | **All Engineers (Day 1)** | Toolchain setup, monorepo layout, zero-Docker builds, booting all 7 services, and inspecting Prometheus/Grafana telemetry. |
| **[02 — Business Domain, Invariants & Scenarios](docs/developer-guide/02-business-domain-and-scenarios.md)** | **Junior $\rightarrow$ Senior & Product** | Multi-tenant B2B2C financial model, ubiquitous glossary, **4 Non-Negotiable Financial Invariants**, and **5 end-to-end scenarios**. |
| **[03 — Java 25 & Spring Boot 4.1.2 Codebase Tour](docs/developer-guide/03-java25-springboot4-codebase-tour.md)** | **Junior $\rightarrow$ Staff Engineers** | Deep-dive into `Virtual Threads`, `ScopedValue`, `StructuredTaskScope`, `Gatherers`, `sealed` pattern matching, `@HttpExchange`, Pub/Sub Near-Cache, and `SKIP LOCKED` Outbox. |
| **[04 — Extending, Maintaining & SRE Playbook](docs/developer-guide/04-extending-and-maintaining-guide.md)** | **Mid-Level $\rightarrow$ Senior / SRE** | Step-by-step recipes for adding risk checks, endpoints, zero-downtime Flyway migrations, polyglot toggles, and production `429`/`409`/`503`/DLQ runbooks. |
| **[05 — System Design, Structure & ADRs](docs/developer-guide/05-system-design-architecture-and-adrs.md)** | **All Levels (Junior $\rightarrow$ Staff)** | Millisecond-by-millisecond `<15ms` latency budget, modular monorepo design, Defense-in-Depth resilience, and **9 Architecture Decision Records (ADRs)**. |
| **[06 — Complete Testing, Load & Chaos Guide](docs/developer-guide/06-performance-load-and-chaos-testing.md)** | **All Levels & SREs** | The **5-Layer Testing Pyramid**, complete inventory across all 12 modules, test authoring templates, and running Virtual Thread & Chaos benchmarks. |
| **[07 — High-Performance Batch Processing Guide](docs/developer-guide/07-high-performance-batch-processing.md)** | **All Levels (Junior $\rightarrow$ Staff)** | Spring Batch 6 + Virtual Thread partitions, $O(1)$ Keyset Seek pagination, checkpointed restarts, `REQUIRES_NEW` DLQ quarantine, and EOD reconciliation. |
| **[Architecture Deep-Dive](docs/architecture/architecture-deep-dive.md)** | **Architects & Staff Engineers** | Service boundary rationale across all 7 microservices, 4-tier hybrid streaming/batch/lakehouse architecture, and polyglot persistence matrix. |
| **[Technical Specification & Module Graph](docs/implementation_plan.md)** | **All Engineers** | End-to-end module dependency graph, component specifications, and verification blueprint. |
| **[DEV.to Technical Blog Series (30 Posts)](docs/blog-series/00-editorial-roadmap.md)** | **Beginners $\rightarrow$ Principal Perf Engineers** | 5 complete series covering **Spring Boot Microservices from Scratch (8 parts)**, **Stack Anatomy (5 parts)**, **Cloud-Native Blueprint (6 parts)**, **Java 25 & Spring Boot 4 (6 parts)**, and **Performance Engineering & JVM Profiling Lab (5 parts)**. |
| **[Master Study Guide & Staff Engineering Syllabus](docs/blog-series/01-mastery-curriculum-and-staff-study-guide.md)** | **Junior $\rightarrow$ Staff / Perf Prep** | 5-milestone curriculum pairing all 30 blogs + 7 guides with **Little's Law & USL capacity math**, **7 break-and-prove chaos & JFR labs**, **12 Staff interview defense Q&As**, and **3 fintech capstones**. |

---

## 8. Repository Structure

```text
ariel-system/
├── .github/workflows/ci.yml                               # GitHub Actions CI (Java 25, Gradle 9.5, Node 24 Actions)
├── AGENTS.md                                              # AI Coding Agent Constitution & Architectural Guardrails
├── CONTRIBUTING.md / SECURITY.md / CHANGELOG.md / LICENSE # Open-Source Governance, Security Policy & MIT License
├── settings.gradle / build.gradle                         # Root Gradle 9.5 Groovy DSL Multi-Project Configuration
├── gradle/libs.versions.toml                              # Centralized Version Catalog (Spring Boot 4.1.2, Batch 6.0.6)
├── buildSrc/                                              # Shared Gradle Groovy Convention Plugins (Java 25 + ZGC)
├── libs/                                                  # 4 Reusable Platform Starters
│   ├── ariel-common-domain/                               # Java 25 records, sealed RiskDecision, ScopedValue context
│   ├── ariel-observability-starter/                       # Correlation filter, RFC 9457 ProblemDetails & Resilience4j Metrics
│   ├── ariel-cache-starter/                               # L1 Caffeine + L2 Redis Near-Cache, Pub/Sub & Lua Idempotency
│   └── ariel-outbox-starter/                              # SKIP LOCKED Transactional Outbox & verified Kafka relay
├── services/                                              # 7 Independently Deployable Microservices
│   ├── ariel-edge-gateway/                                # Port 8080: API Gateway, Redis Lua Rate Limiter & Routing
│   ├── ariel-ingestion-service/                           # Port 8081: Idempotency Barrier & Fast-Path Orchestrator
│   ├── ariel-risk-engine/                                 # Port 8082: Sub-5ms Parallel StructuredTaskScope Risk Engine
│   ├── ariel-ledger-service/                              # Port 8083: ACID Balance, Ledger & Transactional Outbox
│   ├── ariel-stream-processor/                            # Port 8084: Kafka Consumer, Gatherers, ClickHouse & Scylla Sinks
│   ├── ariel-query-service/                               # Port 8085: CQRS Read-Model ClickHouse/Scylla & Near-Cache API
│   └── ariel-batch-processor/                             # Port 8086: Spring Batch 6 + Virtual Thread Partition Engine
├── deploy/
│   ├── docker/Dockerfile.java25-cds                       # Multi-stage Java 25 + Layered Boot + AppCDS + ZGC Dockerfile
│   ├── observability/                                     # OTel Collector, Grafana Loki 3.2, Prometheus & Grafana provisioning
│   └── k8s/                                               # Multi-AZ K8s Deployments, HPA, CronJob & KEDA Scalers
├── docker-compose.yml                                     # Local Polyglot + Loki/Prometheus/OTel/Grafana Infrastructure
├── tests/                                                 # Performance Lab, Load, System Limits, Chaos & Governance Suites
│   ├── ariel-load-and-chaos-tests/                        # 10k VT, 50k Batch, HdrHistogram CO, JFR, SQL Plan, USL & Chaos Tests
│   ├── k6/ariel-scale-and-chaos.js                        # Open-Loop (ramping-arrival-rate) Grafana k6 P99.9 Autoscaling Script
│   └── load-test.sh                                       # End-to-End Fast-Path & Idempotency Smoke Script
├── .agents/                                               # AI Subagent Personas, Procedural Skills, Hooks, Rules & Prompts
└── docs/                                                  # PlantUML Diagrams, Developer Guides (01–07) & 30-Post Blog Curriculum
```

---

## 9. Contributing, Security & License

- **Contributing**: See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, coding conventions, architectural governance rules, and PR guidelines.
- **Security**: See [SECURITY.md](SECURITY.md) for responsible disclosure instructions and built-in security controls.
- **Release History**: See [CHANGELOG.md](CHANGELOG.md) for versioned release notes.
- **License**: Distributed under the **MIT License** — see [LICENSE](LICENSE) for details.
