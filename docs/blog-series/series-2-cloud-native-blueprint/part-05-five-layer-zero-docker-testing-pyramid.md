---
title: "How Elite Teams Test Microservices: Running 7 Services, Load & Chaos Suites Locally with Zero Docker"
published: false
description: "How we test 7 microservices and 4 starters in seconds with zero Docker required—plus deterministic runs even when live containers run."
tags: microservices, testing, architecture, devops
series: "Beyond CRUD Microservices: Cloud-Native Blueprint"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

You can tell within five minutes of cloning a microservice repository whether the team ships with confidence or prays before every Friday deploy.

In struggling microservice orgs, `./gradlew check` demands 16 GB of Docker Desktop RAM to boot PostgreSQL, Redis, Kafka, ClickHouse, and ScyllaDB containers—taking 9 minutes to fail on a flaky port binding. Worse yet is the **inverse trap**: tests pass in sterile offline CI, then mysteriously explode on a developer's laptop *because* they happen to have `docker compose up -d` running on `localhost:6379`!

In [**Project Ariel**](https://github.com/linhtch90/ariel-system)—our 12-module monorepo (`7 microservices` + `4 platform starters` + `1 load, chaos & governance suite`)—every single JUnit 5 test runs out-of-the-box in seconds with **zero Docker containers required**, and passes **100% deterministically** even when all five stateful clusters are actively running on localhost.

{% github linhtch90/ariel-system %}

Here is how we engineered our **5-Layer Testing Pyramid**, automated architecture governance, chaos fault-injection suite, and production SRE incident playbooks.

---

## 1. The 5-Layer Zero-Docker Testing Pyramid

Rather than relying on slow end-to-end cluster environments to catch basic wiring or concurrency bugs, Project Ariel stratifies verification across five fast, complementary layers ([`06-performance-load-and-chaos-testing.md`](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/06-performance-load-and-chaos-testing.md)):

```text
                    ▲
                   / \   Layer 5: External Cluster Spike & Autoscaling (Grafana k6)
                  /───\    1,000 VUs -> K8s HPA (3->100 pods) & KEDA (3->64 pods)
                 /     \
                /───────\  Layer 4: In-Process Load, Backpressure & 4 Chaos Suites
               /         \   10k VT (23.5k RPS), 50k Batch (22.3k/s), Bulkhead & Outages
              /───────────\
             /             \ Layer 3: Automated Architectural Governance
            /───────────────\  Zero @Autowired fields, pure records/sealed DTOs, .web rules
           /                 \
          /───────────────────\ Layer 2: Spring Boot 4.1 HTTP, Flyway & Batch Slices
         /                     \  @AutoConfigureMockMvc + @MockitoBean + RFC 9457 + H2 PG
        /───────────────────────\
       /                         \ Layer 1: Pure Domain, Concurrency & Adapter Unit Tests
      /___________________________\  ScopedValue, StructuredTaskScope, Single-Flight & CQL
```

| Pyramid Layer | Feedback Speed | Docker Required? | Representative Suites & What They Prove |
| :--- | :---: | :---: | :--- |
| **L1: Domain & Adapter Unit** | `< 0.5 s` | **No** | `TwoTierNearCacheTest` (20-thread stampede coalescing), `ParallelRiskEvaluationServiceTest`, `PolyglotClientsTest` |
| **L2: Boot HTTP / JPA / Batch** | `1 – 3 s` | **No** | `LedgerCommandServiceIntegrationTest`, `BatchJobsAndControllerIntegrationTest`, `EdgeGatewayControllerIntegrationTest` |
| **L3: Architecture Governance** | `< 0.3 s` | **No** | `ArielArchitectureGovernanceTest` across all 19 production components & 16 domain contracts |
| **L4: Load, Limits & Chaos** | `2 – 5 s` | **No** | `HighLoadLatencyBenchmarkTest`, `HighVolumeBatchProcessingBenchmarkTest`, `SystemLimitsAndBackpressureTest`, `ChaosFaultInjectionResilienceTest` |
| **L5: Live Cluster Spike (`k6`)** | `4 mins` | K8s / Compose | `tests/k6/ariel-scale-and-chaos.js` validating `p(99)<15ms` & `10%` idempotent retry replay |

---

## 2. Dual-Mode Determinism: Offline *and* Live-Container Safe

How do you make `@SpringBootTest` suites pass identically on an airplane Wi-Fi *and* next to live `localhost` containers? In [`tests/AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/tests/AGENTS.md), we enforce four architectural seams:

1. **Conditional Socket Listeners & `ObjectProvider` Fallbacks**: Background socket consumers—such as `RedisMessageListenerContainer` (`ariel.cache.pubsub.enabled=true`), ScyllaDB `CqlSession` (`ariel.scylla.enabled=true`), and `@KafkaListener(autoStartup = "${ariel.stream.kafka-listener.auto-startup:false}")`—are gated behind properties, while `OutboxRelayWorker` and `ParallelRiskEvaluationService` resolve `KafkaTemplate` and `StringRedisTemplate` via Spring's `ObjectProvider.getIfAvailable()`. Offline contexts never hang waiting on dead TCP ports.
2. **Namespaced Flyway Histories Across Multi-Service Classpaths**: Because `tests:ariel-load-and-chaos-tests` imports both `ariel-ledger-service` and `ariel-batch-processor`, putting two `V1__*.sql` files in `db/migration` would cause a Flyway checksum/version collision! `ariel-batch-processor` isolates its schema under `classpath:db/batch-migration` with `spring.flyway.table=flyway_batch_schema_history`, backed by H2 in `MODE=PostgreSQL` (`ddl-auto: validate`).
3. **Deterministic Test Context Overrides**: Every `@SpringBootTest` disables background OTLP metric push attempts (`management.otlp.metrics.export.enabled=false`), uses Spring Boot 4.1.2's relocated `@MockitoBean` and `@AutoConfigureMockMvc`, and sets `spring.batch.job.enabled=false` or `ariel.outbox.initial-delay-ms=600000` so background schedulers never race assertions.
4. **Per-Run `UUID.randomUUID()` Namespace Isolation**: Every integration test generates fresh per-run tenant and idempotency identifiers.

Look at how [`LedgerCommandServiceIntegrationTest.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/test/java/io/ariel/ledger/service/LedgerCommandServiceIntegrationTest.java) tests real Flyway SQL migrations, ACID outbox staging, and `@Version` optimistic locking in `<1.5s` without spinning up a single container:

```java
@SpringBootTest(properties = {
        "ariel.outbox.initial-delay-ms=600000", // Pause background poller so test controls relay timing
        "ariel.outbox.poll-interval-ms=600000",
        "management.otlp.metrics.export.enabled=false"
})
@AutoConfigureMockMvc
class LedgerCommandServiceIntegrationTest {

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void optimisticLockingVersionPreventsLostUpdatesOnConcurrentAccountModification() {
        accountBalanceRepository.saveAndFlush(new AccountBalanceEntity(
                "acc-optimistic-1", "tenant-fin", new BigDecimal("500.00"), "USD", Instant.now()));

        AccountBalanceEntity snapshotA = accountBalanceRepository.findById("acc-optimistic-1").orElseThrow();
        AccountBalanceEntity snapshotB = accountBalanceRepository.findById("acc-optimistic-1").orElseThrow();

        snapshotA.applyMovement(new BigDecimal("100.00"), Instant.now());
        accountBalanceRepository.saveAndFlush(snapshotA); // Increments @Version from 0 -> 1

        snapshotB.applyMovement(new BigDecimal("50.00"), Instant.now());
        assertThatThrownBy(() -> accountBalanceRepository.saveAndFlush(snapshotB))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }
}
```

> **Production War Story: The 24-Hour Redis Ghost & The Java 25 Classfile `69.0` Crash**
> Two subtle testing bugs taught us unforgettable lessons while hardening Ariel. First, our HTTP ingestion tests originally used hardcoded headers like `Idempotency-Key: idem-http-1`. In clean GitHub Actions runners, Redis wasn't running, so tests passed. On developer workstations with a live Redis container on `:6379`, Run #1 cached `idem-http-1` with a 24-hour TTL—causing Run #2 ten seconds later to short-circuit with `HTTP 200 OK` (`idempotentReplay=true`) instead of `HTTP 202 Accepted`! Switching to `"idem-http-" + UUID.randomUUID()` made live-container runs 100% idempotent-safe.
> Second, compiling with Java 25 (`--enable-preview`) emits bytecode **classfile version `69.0` (`65535`)**, which immediately crashed shaded ASM scanners inside `ArchUnit 1.4.0` (`Unsupported class file major version 69`). Deleting the third-party dependency and writing `ArielArchitectureGovernanceTest` directly on Java 25 native reflection (`Class.isRecord()`, `Class.isSealed()`) made our architecture checks 10x faster and immune to JDK upgrade breakage!

---

## 3. Inside Layers 3 & 4: Governance, Load Limits & 4 Chaos Experiments

Architectural erosion—like sneaking `@Autowired` onto private fields or injecting a `JpaRepository` straight into a `@RestController`—usually slips in during rushed PRs. [`ArielArchitectureGovernanceTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java) turns clean-architecture rules into build-breaking unit assertions in `<300ms`:

```java
@Test
void allCommonDomainContractsAreJava25RecordsOrSealedInterfaces() {
    for (Class<?> contract : DOMAIN_CONTRACTS) {
        boolean isRecordOrSealed = contract.isRecord() || contract.isSealed();
        assertThat(isRecordOrSealed)
                .as("Domain contract %s must be a Java 25 record or sealed interface", contract.getName())
                .isTrue();
    }
}

@Test
void allWebControllersResideInWebPackageAndNeverInjectRepositoriesDirectly() {
    for (Class<?> controller : WEB_CONTROLLERS) {
        assertThat(controller.isAnnotationPresent(RestController.class)).isTrue();
        assertThat(controller.getPackageName()).endsWith(".web");
        for (Field field : controller.getDeclaredFields()) {
            assertThat(Repository.class.isAssignableFrom(field.getType())).isFalse();
        }
    }
}
```

Once structural boundaries hold, Layer 4 hammers concurrency limits and injects real production faults in-process:

- **10,000-VT Fast-Path & 50,000-Row Batch Benchmarks**: [`HighLoadLatencyBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighLoadLatencyBenchmarkTest.java) drives `10,000` concurrent Virtual Thread transactions at **`~21,800–23,500 RPS` (`13.6ms P99`)**, while [`HighVolumeBatchProcessingBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighVolumeBatchProcessingBenchmarkTest.java) streams `50,000` valid rows + `20` injected poison pills across 8 Virtual Thread partitions at **`22,300+ records/sec`** with exact 5-tenant settlement reconciliation.
- **Noisy-Neighbor & Bulkhead Saturation**: [`SystemLimitsAndBackpressureTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/SystemLimitsAndBackpressureTest.java) fires `250` requests from `tenant-noisy-attacker` (throttling `150` with `HTTP 429 TENANT_RATE_LIMIT_EXCEEDED`) while proving `tenant-vip-enterprise` suffers **`0%` packet loss**, and saturates a 10-permit `SemaphoreBulkhead` across 50 Virtual Threads to verify instant `BulkheadFullException` load shedding.
- **4 Automated Chaos Experiments** ([`ChaosFaultInjectionResilienceTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ChaosFaultInjectionResilienceTest.java)):
  1. **Chaos 1 (Risk Engine Outage)**: 100 consecutive failures trip Resilience4j `CircuitBreaker` `OPEN`; call `#101` fails fast with `CallNotPermittedException`.
  2. **Chaos 2 (`400ms` Dependency Hang vs. `25ms` Deadline)**: `StructuredTaskScope` interrupts hung subtasks in `~28ms` and degrades cleanly to `RiskDecision.ManualReviewRequired`.
  3. **Chaos 3 (Total Redis L2 Blackout)**: Every `StringRedisTemplate` call throws `RedisConnectionFailureException`; `TwoTierNearCache` and `RedisIdempotencyService` survive with **zero downtime** via L1 Caffeine and `ConcurrentHashMap` local locks.
  4. **Chaos 4 (`5,000`-Event Kafka Flood + `25` Poison Pills)**: Processes `5,000/5,000` valid events into ClickHouse & ScyllaDB while quarantining all `25` corrupt records into `ariel.dlq`.

You don't need an external service mesh to verify deadline cancellation or total cache cluster blackouts—deterministic fault injection in JUnit 5 catches regressions on every commit:

```java
@Test
void chaos3_totalRedisClusterOutageDegradesGracefullyToL1CaffeineAndLocalLocks() {
    StringRedisTemplate brokenRedis = Mockito.mock(StringRedisTemplate.class);
    Mockito.when(brokenRedis.opsForValue())
            .thenThrow(new RedisConnectionFailureException("CHAOS: Redis Cluster Down"));
    Mockito.when(brokenRedis.execute(Mockito.any(), Mockito.anyList(), Mockito.any(), Mockito.any()))
            .thenThrow(new RedisConnectionFailureException("CHAOS: Redis Cluster Down"));

    var nearCache = new TwoTierNearCache(brokenRedis, 1000, Duration.ofMinutes(1), Duration.ofMinutes(10));
    var idempotencyService = new RedisIdempotencyService(nearCache, brokenRedis);

    // 1. Near-Cache survives via source loader + L1 Caffeine
    assertThat(nearCache.getOrLoad("tenant:rule:chaos", _ -> "FALLBACK_RULE_OK"))
            .isEqualTo("FALLBACK_RULE_OK");

    // 2. Idempotency barrier survives via local ConcurrentHashMap lock + L1 replay
    var status1 = idempotencyService.tryAcquire("tenant-1", "idem-redis-down", Duration.ofSeconds(30));
    String lockKey = ((RedisIdempotencyService.IdempotencyStatus.Acquired) status1).namespacedKey();
    idempotencyService.markCompleted(lockKey, "{\"status\":\"SURVIVED_REDIS_OUTAGE\"}");

    assertThat(idempotencyService.tryAcquire("tenant-1", "idem-redis-down", Duration.ofSeconds(30)))
            .isInstanceOf(RedisIdempotencyService.IdempotencyStatus.Completed.class);
}
```

![Project Ariel Request & Fault Isolation Sequence](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png)

---

## 4. From ADRs to Actionable Production SRE Runbooks

Tests verify *what* the code does; **Architecture Decision Records (`ADR-001`–`ADR-009`)** in [`05-system-design-architecture-and-adrs.md`](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/05-system-design-architecture-and-adrs.md) document *why* we chose each trade-off, and **SRE Runbooks** in [`04-extending-and-maintaining-guide.md`](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/04-extending-and-maintaining-guide.md) tell on-call engineers *how* to respond at 3:00 AM:

| ADR | Architectural Choice & Rejected Alternative | Automated Test Verifying the ADR |
| :--- | :--- | :--- |
| **`ADR-001`** | **Java 25 Virtual Threads + `StructuredTaskScope`** over Reactive WebFlux | `HighLoadLatencyBenchmarkTest` (`10k` VTs, `13.6ms P99`) & `Chaos 2` (`25ms` deadline) |
| **`ADR-004`** | **Two-Tier Near-Cache (`Caffeine` + `Redis 8`)** over Redis-only | `TwoTierNearCacheTest` (20-thread single-flight) & `Chaos 3` (Redis blackout) |
| **`ADR-006`** | **Transactional Outbox (`SKIP LOCKED`)** over 2PC / Dual-Writes | `TransactionalOutboxStarterTest` & `LedgerCommandServiceIntegrationTest` |
| **`ADR-009`** | **Spring Batch 6 + $O(1)$ Keyset Seek** over `LIMIT/OFFSET` loops | `HighVolumeBatchProcessingBenchmarkTest` (`50k` rows, `22.3k/sec`) |

Every failure mode verified in Layer 4 emits a standardized **RFC 9457 `ProblemDetail`** (`correlationId` + `tenantId`) mapped directly to an incident runbook:

| HTTP / Metric Signal | Error Code | Root Cause | On-Call Diagnosis & Mitigation |
| :--- | :--- | :--- | :--- |
| **`HTTP 429`** | `TENANT_RATE_LIMIT_EXCEEDED` | Tenant exhausted Redis Lua token-bucket burst quota. | Inspect `tenantId` in `ProblemDetail`; verify partner burst traffic or tune `ariel.gateway.rate-limit.burst-capacity`. |
| **`HTTP 409`** | `DUPLICATE_IN_FLIGHT_REQUEST` | Client sent parallel duplicate `Idempotency-Key` while `__IN_PROGRESS__` lock is active. | Normal guard against client double-tap; subsequent retry after `<15ms` returns `200 OK` (`idempotentReplay: true`). |
| **`HTTP 503`** | `CIRCUIT_BREAKER_OPEN` | Downstream error rate tripped Resilience4j `CircuitBreaker` `OPEN`. | Check `/actuator/health` & `/actuator/prometheus` on downstream service; circuit half-opens automatically on recovery. |
| **Kafka Lag / `ariel.dlq`** | Consumer lag `> 5,000` or DLQ > 0 | Flash-sale surge or malformed producer schema. | KEDA scales `ariel-stream-processor` `3 -> 64` pods automatically; inspect quarantined payloads in `ariel.dlq` / `batch_dead_letters`. |

---

## 5. Run It Locally

Clone the repository and execute all 12 modules—unit, HTTP/JPA/Batch integration, architecture governance, 10k-VT load, 50k-row batch, backpressure, and all 4 chaos experiments—right now with **zero Docker containers**:

```bash
git clone https://github.com/linhtch90/ariel-system.git
cd ariel-system

# Run the entire 12-module 5-Layer Test Pyramid (Layers 1 through 4)
./gradlew check

# Re-run Architecture Governance, Backpressure Limits & 4 Chaos Experiments with live logs
./gradlew :tests:ariel-load-and-chaos-tests:test --info --rerun-tasks
```

---

## Series Navigation & Companion Reading

- **Series Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **Previous in Series 2**: [Part 4 — Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Outbox & DLQs](./part-04-distributed-reliability-without-2pc.md)
- **Next in Series 2**: [Part 6 — Day-2 Kubernetes Engineering: Fast-Boot Containers, Multi-AZ Probes, Zero-Downtime Flyway & HPA vs. KEDA](./part-06-day2-kubernetes-appcds-and-autoscaling.md)
- **Companion Deep-Dives**:
  - [Series 1, Part 1 — The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 `buildSrc` & AppCDS Docker](../series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md)
  - [Series 3, Part 5 — Surviving a 100x Flash Sale & Total Redis Blackout: Chaos Engineering with Java 25 & Resilience4j](../series-3-java25-and-springboot4/part-05-chaos-engineering-flash-sales-and-resilience4j.md)
  - [Series 3, Part 6 — Agentic Engineering in Production: Building an AI-Native Java 25 Monorepo with `AGENTS.md`, Skills & Hooks](../series-3-java25-and-springboot4/part-06-agentic-engineering-in-production.md)
