---
title: "Surviving a 100x Flash Sale & Total Redis Blackout: Chaos Engineering with Java 25 & Resilience4j"
published: false
description: "Prove Java 25 resilience in JUnit 5: SemaphoreBulkhead on Virtual Threads, noisy-neighbor 429s, and 4 automated Resilience4j chaos tests."
tags: java, springboot, testing, cloudnative
series: "23k RPS Fintech Engine on Java 25 & Spring Boot 4"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

Most microservice "resilience" configurations are YAML wishful thinking. Teams paste Resilience4j properties into `application.yml`, ship to production, and only discover during a **100x Black Friday flash sale** or a **Redis cluster failover** that their thread-pool bulkhead stripped trace contexts, their circuit breaker never exported metrics to Prometheus, or a hung downstream socket wedged every pod in the fleet.

In [**Project Ariel**](https://github.com/linhtch90/ariel-system), fault tolerance is not a slide deck—it is continuously verified in pure JUnit 5 inside [`tests:ariel-load-and-chaos-tests`](https://github.com/linhtch90/ariel-system/tree/main/tests/ariel-load-and-chaos-tests) in seconds, with zero external containers required:

| Verification Suite | Scenario Under Test | Target Invariant | Verified Result |
| :--- | :--- | :--- | :--- |
| [`HighLoadLatencyBenchmarkTest`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighLoadLatencyBenchmarkTest.java) | `10,000` Virtual Thread fast-path txns (`64` VUs) | `<15ms P99` & `>20k RPS` | **`21k–23.5k+ RPS` • `P50 0.5ms` • `P99 13.6ms`** |
| [`SystemLimitsAndBackpressureTest`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/SystemLimitsAndBackpressureTest.java) | Noisy-neighbor `250`-req flood + Bulkhead spike | `0%` VIP packet loss | **`150` `HTTP 429` shed • `100/100` VIP OK** |
| [`ChaosFaultInjectionResilienceTest`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ChaosFaultInjectionResilienceTest.java) | Risk outage, `400ms` hang, Redis crash, DLQ flood | Zero cascading outages | **`OPEN` fail-fast • `28ms` cancel • `25/25` DLQ** |

{% github linhtch90/ariel-system %}

![Project Ariel Multi-Layer Scaling & Micrometer-Bound Resilience4j Topology](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png)

---

## 1. Why `SemaphoreBulkhead` (Never `ThreadPoolBulkhead`) Is Mandatory on Java 25

Resilience4j ships two bulkhead implementations: `ThreadPoolBulkhead` and `SemaphoreBulkhead`. On Java 17 platform-thread stacks, teams often reached for `ThreadPoolBulkhead` to isolate blocking HTTP clients on dedicated pools.

**On Java 25 Virtual Threads, `ThreadPoolBulkhead` is an anti-pattern:**
1. **It breaks `ScopedValue` lexical inheritance**: Dispatching work onto a separate pooled thread escapes the caller's `ScopedValue.where(RequestContextHolder.CONTEXT, ctx)` scope—wiping out correlation, tenant, and idempotency headers on outbound `@HttpExchange` calls.
2. **Virtual threads are *already* cheap**: You don't need an extra OS thread pool to isolate blocking I/O; you need an ultra-fast atomic permit counter (`SemaphoreBulkhead`) so a degraded downstream service cannot pin `50,000` in-flight sockets and exhaust heap or HikariCP connections.

In [`libs:ariel-observability-starter`](https://github.com/linhtch90/ariel-system/tree/main/libs/ariel-observability-starter), we model externalized thresholds as an immutable Java 25 `record` ([`ArielResilienceProperties.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielResilienceProperties.java)) and auto-bind both registries to Micrometer in [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java):

```java
@ConfigurationProperties(prefix = "ariel.resilience")
public record ArielResilienceProperties(
        float failureRateThreshold,
        int slidingWindowSize,
        long waitDurationInOpenStateMs,
        long slowCallDurationThresholdMs,
        float slowCallRateThreshold,
        int bulkheadMaxConcurrentCalls,
        long bulkheadMaxWaitDurationMs
) {
    public ArielResilienceProperties {
        failureRateThreshold = failureRateThreshold <= 0 ? 50.0f : failureRateThreshold;
        slidingWindowSize = slidingWindowSize <= 0 ? 100 : slidingWindowSize;
        waitDurationInOpenStateMs = waitDurationInOpenStateMs <= 0 ? 10_000L : waitDurationInOpenStateMs;
        slowCallDurationThresholdMs = slowCallDurationThresholdMs <= 0 ? 200L : slowCallDurationThresholdMs;
        slowCallRateThreshold = slowCallRateThreshold <= 0 ? 80.0f : slowCallRateThreshold;
        bulkheadMaxConcurrentCalls = bulkheadMaxConcurrentCalls <= 0 ? 500 : bulkheadMaxConcurrentCalls;
        bulkheadMaxWaitDurationMs = bulkheadMaxWaitDurationMs < 0 ? 10L : bulkheadMaxWaitDurationMs;
    }
}
```

Inside `ArielObservabilityAutoConfiguration`, every service automatically receives Spring-managed registries wired directly into `/actuator/prometheus` via `TaggedCircuitBreakerMetrics` and `TaggedBulkheadMetrics`, while [`GlobalProblemDetailExceptionHandler.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java) translates tripped guards into **RFC 9457 `ProblemDetail`** payloads enriched from `ScopedValue<RequestContext>`:

```java
@Bean
@ConditionalOnMissingBean
public BulkheadRegistry arielBulkheadRegistry(
        ArielResilienceProperties props,
        ObjectProvider<MeterRegistry> meterRegistryProvider
) {
    BulkheadConfig config = BulkheadConfig.custom()
            .maxConcurrentCalls(props.bulkheadMaxConcurrentCalls())
            .maxWaitDuration(Duration.ofMillis(props.bulkheadMaxWaitDurationMs()))
            .build();

    BulkheadRegistry registry = BulkheadRegistry.of(config);
    MeterRegistry meterRegistry = meterRegistryProvider.getIfAvailable();
    if (meterRegistry != null) {
        TaggedBulkheadMetrics.ofBulkheadRegistry(registry).bindTo(meterRegistry);
    }
    return registry;
}
```

Then [`IngestionOrchestrationUseCase.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java#L136-L141) wraps the synchronous Risk Engine call directly on the caller's virtual thread—preserving `ScopedValue` headers and calling `idempotencyService.releaseOnFailure(lockKey)` if either guard trips:

```java
RiskDecision decision = Bulkhead.decorateSupplier(
        riskBulkhead,
        CircuitBreaker.decorateSupplier(riskCircuitBreaker, () -> riskEngineClient.evaluate(riskReq))
).get();
```

---

## 2. Flash-Sale Benchmarking, Noisy Neighbors & Bulkhead Shedding

How do we verify both **peak speed** (`23,500+ RPS`) and **hard backpressure limits**? We separate steady-state load from capacity-saturation tests.

> **Production War Story:** When we first wrote `HighLoadLatencyBenchmarkTest`, we naively submitted `10,000` tasks into `Executors.newVirtualThreadPerTaskExecutor()` with zero client-side pacing. Within `2 milliseconds`, all `10,000` virtual threads hit `IngestionOrchestrationUseCase` simultaneously—instantly exceeding our `500`-permit `SemaphoreBulkhead` and failing `9,500` calls with `BulkheadFullException`! Our bulkhead wasn't broken; it had just saved the service from a 10,000-way thundering herd. Bounding the load generator with `new Semaphore(64)` (modeling `64` concurrent virtual users firing back-to-back requests) yielded our true sustained pipeline curve: **`~23,500 RPS` at `0.5ms P50` and `13.6ms P99`**.

To prove those protective ceilings work under attack, [`SystemLimitsAndBackpressureTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/SystemLimitsAndBackpressureTest.java) hammers both layers directly:

1. **Noisy-Neighbor Rate-Limit Isolation**: `"tenant-noisy-attacker"` blasts `250` requests against a `100`-token burst bucket ([`RedisTokenBucketRateLimiter.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java)). Exactly `100` pass and `150` are rejected with `HTTP 429 TENANT_RATE_LIMIT_EXCEEDED`, while `"tenant-vip-enterprise"` concurrently sends `100` requests with **`0%` packet loss**.
2. **Deterministic `SemaphoreBulkhead` Saturation**: Using two `CountDownLatch` barriers on virtual threads, `10` slow calls acquire and hold all `10` permits (`maxWaitDuration(Duration.ZERO)`). When `40` burst virtual threads arrive mid-slowdown, `40/40` are shed instantaneously via Java 25's unnamed catch variable `catch (BulkheadFullException _)`:

```java
Bulkhead bulkhead = Bulkhead.of("risk-saturation-test", BulkheadConfig.custom()
        .maxConcurrentCalls(10)
        .maxWaitDuration(Duration.ZERO)
        .build());

// After 10 virtual threads acquire and hold all 10 permits via CountDownLatch:
for (int i = 0; i < 40; i++) {
    excessFutures.add(executor.submit(() -> {
        try {
            Bulkhead.decorateRunnable(bulkhead, succeededCalls::incrementAndGet).run();
        } catch (BulkheadFullException _) {
            rejectedByBulkhead.incrementAndGet();
        }
    }));
}
// Asserts succeededCalls == 10 and rejectedByBulkhead == 40
```

---

## 3. Walking Through All 4 Automated Chaos Experiments

Rather than hoping failure recovery works in staging, [`ChaosFaultInjectionResilienceTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ChaosFaultInjectionResilienceTest.java) injects four catastrophic infrastructure faults and asserts exact recovery invariants:

### Chaos 1: Downstream Risk Outage $\rightarrow$ `CircuitBreaker` Trips `OPEN`
We inject a `RiskEngineClient` throwing `"CHAOS_INJECTED: Risk Engine Connection Refused"`. After `100` calls fill the sliding window (`failureRateThreshold = 50%`), call `#101` never touches a network socket—it fails fast in nanoseconds with `CallNotPermittedException` (mapped to `503 Service Unavailable` RFC 9457 `ProblemDetail`), while `idempotencyService.releaseOnFailure(lockKey)` clears the failed lock so client retries succeed once Risk recovers:

```java
for (int i = 0; i < 100; i++) {
    var ctx = new RequestContext("corr-cb-" + i, "tenant-chaos", "idem-cb-" + i, Instant.now());
    assertThatThrownBy(() -> RequestContextHolder.callWith(ctx, () -> useCase.processTransaction(cmd)))
            .isInstanceOf(RuntimeException.class);
}

// Call #101 short-circuits immediately in memory (CircuitBreaker is OPEN)
var openCtx = new RequestContext("corr-cb-open", "tenant-chaos", "idem-cb-open", Instant.now());
assertThatThrownBy(() -> RequestContextHolder.callWith(openCtx, () -> useCase.processTransaction(cmd)))
        .isInstanceOf(CallNotPermittedException.class);
```

### Chaos 2: `400ms` Dependency Hang vs. `25ms` `StructuredTaskScope` Deadline
What if a downstream dependency doesn't refuse connections, but silently hangs for `400ms`? We override `TwoTierNearCache.getOrLoad(...)` with `Thread.sleep(400)` and invoke [`ParallelRiskEvaluationService`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-risk-engine/src/main/java/io/ariel/risk/service/ParallelRiskEvaluationService.java) configured with a `25ms` deadline:

```java
try (var scope = StructuredTaskScope.open(
        StructuredTaskScope.Joiner.<Double>awaitAllSuccessfulOrThrow(),
        cf -> cf.withName("risk-evaluation-scope")
                .withTimeout(Duration.ofMillis(deadlineMillis)))) {

    var velocityTask = scope.fork(() -> evaluateAccountVelocity(request));
    var ruleTask     = scope.fork(() -> evaluateTenantRules(request));
    var anomalyTask  = scope.fork(() -> evaluateAnomalyHeuristics(request));

    scope.join();
    // ...
} catch (Exception e) {
    return new RiskDecision.ManualReviewRequired(
            0.65, "DEGRADED_FALLBACK_QUEUE", "Fallback triggered: " + e.getMessage(), elapsedMicros);
}
```

Java 25's `StructuredTaskScope` interrupts all sibling virtual threads at **`~28ms`**—cutting a `400ms` tail-latency stall by **93%** and degrading gracefully to `RiskDecision.ManualReviewRequired` instead of dropping the customer's checkout!

### Chaos 3: Total Redis L2 Cluster Blackout Mid-Flight
We wire a Mockito `StringRedisTemplate` that throws `RedisConnectionFailureException("CHAOS: Redis Cluster Down")` on every `opsForValue()` read and every Lua `execute(...)` call:

```java
String val = nearCache.getOrLoad("tenant:rule:chaos", _ -> "FALLBACK_RULE_OK");
assertThat(val).isEqualTo("FALLBACK_RULE_OK");

var status1 = idempotencyService.tryAcquire("tenant-1", "idem-redis-down", Duration.ofSeconds(30));
assertThat(status1).isInstanceOf(RedisIdempotencyService.IdempotencyStatus.Acquired.class);
```

Both `TwoTierNearCache` and `RedisIdempotencyService` catch the Redis failure, fall back seamlessly to **Caffeine L1** and pod-local concurrency locks, and complete idempotent replay cycles with **zero unhandled exceptions and zero downtime**.

### Chaos 4: `5,000`-Event Kafka Flood + `25` Poison Pills $\rightarrow$ `ariel.dlq`
Finally, we blast `ValidatedTransactionStreamProcessor` with `5,025` raw JSON messages—`5,000` valid `ValidatedTransactionEvent` records interleaved every `200` items with `{"corrupted_poison_pill": true, "transactionId": null}`:

```java
int processed = processor.processRawBatch(floodBatch);

assertThat(processed).isEqualTo(5_000);
assertThat(sink.getClickHouseCountForTenant("tenant-flood")).isEqualTo(5_000);
assertThat(processor.getDlqBuffer()).hasSize(25);
```

Java 25's `Gatherers.windowFixed(100)` flushes **`5,000/5,000`** valid events into ClickHouse and ScyllaDB across parallel virtual threads while routing **`25/25`** poison pills straight into `ariel.dlq` without halting a single micro-batch.

---

## Run It Yourself

Run the entire resilience, load, system-limit, and chaos verification suite in one command via our bundled audit script—or invoke Gradle directly:

```bash
# Option A: Full SRE Resilience Audit (Micrometer bindings + 10k load + 50k batch + limits + 4 Chaos tests)
.agents/skills/resilience-and-scaling-audit/scripts/run-resilience-benchmarks.sh

# Option B: Run only the 4 Chaos fault-injection experiments & system-limit tests
./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "*ChaosFaultInjectionResilienceTest" \
  --tests "*SystemLimitsAndBackpressureTest" --rerun-tasks
```

---

## Series Navigation & Companion Reading

- **🗺️ Master Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **⬅️ Previous (Series 3, Part 4)**: [`part-04-spring-batch-6-virtual-threads-keyset-seek.md`](./part-04-spring-batch-6-virtual-threads-keyset-seek.md) — *22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 + $O(1)$ Keyset Seek*
- **➡️ Next (Series 3, Part 6 — Series Finale)**: [`part-06-agentic-engineering-in-production.md`](./part-06-agentic-engineering-in-production.md) — *Agentic Engineering in Production: Building an AI-Native Java 25 Monorepo with `AGENTS.md`, Skills & Hooks*
- **🔗 Companion Deep-Dives**:
  - **Series 1, Part 5**: [`part-05-observability-resilience-and-keda.md`](../series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md)
  - **Series 2, Part 5**: [`part-05-five-layer-zero-docker-testing-pyramid.md`](../series-2-cloud-native-blueprint/part-05-five-layer-zero-docker-testing-pyramid.md)
  - **Series 2, Part 6**: [`part-06-day2-kubernetes-appcds-and-autoscaling.md`](../series-2-cloud-native-blueprint/part-06-day2-kubernetes-appcds-and-autoscaling.md)
