---
title: "Testing & Running Microservices on Your Laptop (Without Boiling the Ocean)"
published: false
description: "Learn how to test Spring Boot 4 microservices fast using JUnit 5, MockMvc, @MockitoBean, and offline databases, plus how to run the full stack locally."
tags: beginners, springboot, testing, java
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

Congratulations on reaching **Part 8**—the finale of *Spring Boot Microservices from Scratch*!

Across Parts 1–7, we walked through decomposing a system into focused services, building clean `@RestController` APIs with Java `record` DTOs, solving distributed transactions with the Outbox pattern, choosing HTTP `@HttpExchange` over gRPC, streaming events through Kafka, scheduling Spring Batch jobs safely with Kubernetes `CronJob`, and wiring Prometheus + OpenTelemetry + Grafana monitoring.

One practical daily-life question remains:

> **"My system has 7 microservices, PostgreSQL, Redis, Kafka, ClickHouse, and ScyllaDB. Do I seriously have to start 12 servers on my laptop just to test a 5-line code change?!"**

**No!** If changing one line of Java requires booting 12 Docker containers, your laptop fan will sound like a jet engine and your productivity will grind to a crawl. In **Part 8**, we will learn how professional teams structure **fast, zero-Docker automated tests** in [**Project Ariel**](https://github.com/linhtch90/ariel-system), how to spin up the live stack with `docker compose` when you *do* want full end-to-end verification, and where to continue your journey next!

{% github linhtch90/ariel-system %}

---

## 1. The Golden Rule of Microservice Testing: Fast Offline Defaults

In Project Ariel, **every single unit and integration test runs in seconds with zero external Docker containers running**. How?

1. **Pure Business Logic Unit Tests (Milliseconds)**: Classes like `ParallelRiskEvaluationService` and `ValidatedTransactionStreamProcessor` accept plain interfaces via constructor injection, so JUnit 5 tests pass mock or in-memory fakes directly—no Spring startup needed!
2. **HTTP Slice & Integration Tests (`MockMvc` + `@MockitoBean`)**: Test real HTTP JSON serialization, validation, headers, and `ProblemDetail` errors while stubbing out remote microservices (`RiskEngineClient`, `LedgerServiceClient`).
3. **Embedded SQL Compatibility Mode (`H2` in PostgreSQL Mode)**: Database and Spring Batch tests run real Flyway SQL migrations and `@Transactional` queries against an instant in-memory database that resets cleanly after every run.

---

## 2. Anatomy of a Clean Spring Boot 4 HTTP Test

Open [`IngestionControllerIntegrationTest.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/test/java/io/ariel/ingestion/web/IngestionControllerIntegrationTest.java) to see how concise a microservice integration test is in **Spring Boot 4.1**:

```java
@SpringBootTest(properties = "management.otlp.metrics.export.enabled=false")
@AutoConfigureMockMvc
class IngestionControllerIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    // Spring Boot 4's @MockitoBean replaces remote @HttpExchange clients with controllable stubs!
    @MockitoBean
    private RiskEngineClient riskEngineClient;

    @MockitoBean
    private LedgerServiceClient ledgerServiceClient;

    @Test
    void ingestsTransactionOverHttpAndDeduplicatesRetry() throws Exception {
        // 1. Arrange: Tell fake Risk & Ledger clients what to reply
        when(riskEngineClient.evaluate(any()))
                .thenReturn(new RiskDecision.Approved(0.03, "FAST_LANE", 350L));
        when(ledgerServiceClient.recordTransaction(any()))
                .thenReturn(new LedgerEntryDto(
                        "tx-http-101", "corr-101", "tenant-http", "acc-1", "merch-1",
                        new BigDecimal("99.95"), "USD", "US-EAST", 0.03, new BigDecimal("500.00"), Instant.now()
                ));

        String json = """
                {
                  "accountId": "acc-1",
                  "counterpartyId": "merch-1",
                  "amount": 99.95,
                  "currency": "USD",
                  "region": "US-EAST",
                  "deviceFingerprint": "fp-trusted"
                }
                """;

        // Unique UUID key per run so tests stay 100% deterministic even if local Redis is running!
        String idempotencyKey = "idem-http-" + java.util.UUID.randomUUID();

        // 2. Act & Assert (First tap -> HTTP 202 Accepted, idempotentReplay = false)
        mockMvc.perform(post("/api/v1/transactions")
                        .header("X-Tenant-Id", "tenant-http")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.transactionId").value("tx-http-101"))
                .andExpect(jsonPath("$.idempotentReplay").value(false));

        // 3. Act & Assert (Accidental double-tap with same key -> HTTP 200 OK replay, zero double-charge!)
        mockMvc.perform(post("/api/v1/transactions")
                        .header("X-Tenant-Id", "tenant-http")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transactionId").value("tx-http-101"))
                .andExpect(jsonPath("$.idempotentReplay").value(true));
    }
}
```

Look at three small habits in that test that will save you hours of debugging in your own projects:
1. **`management.otlp.metrics.export.enabled=false`**: Tells OpenTelemetry not to waste time trying to push test metrics to `localhost:4318` during unit test runs.
2. **`@MockitoBean`** *(from `org.springframework.test.context.bean.override.mockito.MockitoBean` in Spring Boot 4)*: Cleanly replaces `@HttpExchange` network clients so `Ingestion` can be tested thoroughly without starting `Risk` or `Ledger` servers.
3. **`UUID.randomUUID()` on test keys**: If you happen to have a local Redis container running on `localhost:6379` with a 24-hour cache TTL, randomizing test keys guarantees today's test run never collides with yesterday's cached data!

---

## 3. Running Everything Locally (Two Modes)

Depending on what you are working on, you have two simple workflows documented in [`01-onboarding-and-quickstart.md`](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/01-onboarding-and-quickstart.md):

### Mode A: Fast Daily Development (Zero Docker)
Run the entire 12-module compilation, unit/integration suite, and architectural boundary checks in one command:

```bash
./gradlew check --no-daemon
```

Or run tests for just the single microservice you are editing:

```bash
./gradlew :services:ariel-ingestion-service:test --no-daemon
```

### Mode B: Full End-to-End Local Stack (`docker compose`)
When you want to watch real packets travel through Redis, PostgreSQL 17, Kafka KRaft, ClickHouse, ScyllaDB, Prometheus, and Grafana:

```bash
# 1. Start the local infrastructure & monitoring containers
docker compose up -d

# 2. Boot the Fast-Path microservices (in separate terminals or IDE Run Dashboard)
./gradlew :services:ariel-risk-engine:bootRun
./gradlew :services:ariel-ledger-service:bootRun
./gradlew :services:ariel-ingestion-service:bootRun
./gradlew :services:ariel-edge-gateway:bootRun

# 3. Send a real end-to-end payment through the Edge Gateway (:8080)!
curl -i -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: tenant-acme" \
  -H "Idempotency-Key: pay-demo-001" \
  -d '{
    "accountId": "acc-1001",
    "counterpartyId": "merchant-coffee",
    "amount": 50.00,
    "currency": "USD",
    "region": "US-EAST",
    "deviceFingerprint": "device-ios-01"
  }'

# 4. When finished, stop local containers cleanly
docker compose down
```

---

## 4. Your Graduation Map: Where to Go Next in Project Ariel!

You are no longer a microservices beginner—you now understand the complete end-to-end blueprint of a real Spring Boot distributed system!

Ready to level up from **foundations** to **Staff-Engineer architecture and 23,500+ RPS JVM performance**? Pick whichever of our three advanced series excites you most:

| Your Next Goal | Start Here | What You Will Master |
| :--- | :--- | :--- |
| **"Give me a structured Senior/Staff study syllabus, math & chaos labs"** | [**Master Study Guide & Staff Engineering Syllabus**](../01-mastery-curriculum-and-staff-study-guide.md) | Little's Law pool/partition sizing math, 6 hands-on break-and-prove labs, 12 Staff design interview defense Q&As, and 3 fintech capstones. |
| **"Show me how all 10+ production tools are wired under the hood"** | [**Series 1: `Anatomy of a Modern Fintech Stack` (5 Parts)**](../series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md) | Gradle 9.5 `buildSrc`, AppCDS `<2s` Docker images, Redis Lua scripts, ClickHouse *+* ScyllaDB pairing, and KEDA Kafka-lag autoscaling. |
| **"Teach me senior System Design & Cloud-Native Architecture"** | [**Series 2: `Beyond CRUD Microservices: Cloud-Native Blueprint` (6 Parts)**](../series-2-cloud-native-blueprint/part-01-bounded-contexts-and-monorepo-governance.md) | Preventing distributed monoliths, `<15ms P99` latency budgets, CQRS, zero-2PC invariants, 5-layer chaos testing, and Day-2 Multi-AZ Kubernetes. |
| **"Push Java 25 & Spring Boot 4 to 23,500+ RPS"** | [**Series 3: `23k RPS Fintech Engine on Java 25 & Spring Boot 4` (6 Parts)**](../series-3-java25-and-springboot4/part-01-farewell-reactive-23k-rps-java25.md) | Virtual Threads, JEP 505 `StructuredTaskScope`, `ScopedValue`, `Stream.gather()`, $O(1)$ Keyset Spring Batch 6, Resilience4j Chaos, and AI Agentic Engineering. |
| **"Master JVM Profiling, Coordinated Omission & Performance Physics"** | [**Series 4: `Performance Engineering & JVM Profiling Lab` (5 Parts)**](../series-4-performance-engineering-lab/part-01-coordinated-omission-open-loop-and-microbenchmarks.md) | `HdrHistogram` `P99.99` open-loop benchmarking, JDK Flight Recorder (`jdk.VirtualThreadPinned == 0`), ZGC/AppCDS memory math, SQL `EXPLAIN` gates, and USL saturation knees. |

---

## Full Series 0 Recap (`Spring Boot Microservices from Scratch`)

1. [Part 1 — From Monolith to Microservices: What They Actually Are (By Tracing One $50 Payment)](./part-01-from-monolith-to-microservices.md)
2. [Part 2 — Your First Spring Boot Microservice: Controllers, Java `record` DTOs, Validation & Clean Errors](./part-02-your-first-springboot-microservice.md)
3. [Part 3 — Database-Per-Service & Distributed Transactions: JPA, Flyway & The Outbox Pattern Explained](./part-03-database-per-service-and-distributed-transactions.md)
4. [Part 4 — How Microservices Talk: Why We Chose HTTP (`@HttpExchange`) Over gRPC, Plus API Gateways](./part-04-inter-service-http-vs-grpc-and-api-gateway.md)
5. [Part 5 — Caching & Stream Processing for Beginners: Redis Speedups, Kafka Consumers & Dead-Letter Queues](./part-05-caching-and-kafka-stream-processing.md)
6. [Part 6 — Batch Jobs & Timers in Microservices: Spring Batch 6, `@Scheduled` Traps & Kubernetes `CronJobs`](./part-06-batch-jobs-and-timer-handling.md)
7. [Part 7 — Monitoring & Centralized Logging from Scratch: Prometheus, OpenTelemetry, Loki & Grafana](./part-07-monitoring-setup-prometheus-otel-grafana.md)
8. **Part 8 — Testing & Running Microservices on Your Laptop (Without Boiling the Ocean)** *(You are here!)*
