---
title: "Farewell Reactive Boilerplate: Hitting 23,500 RPS & 13.6ms P99 with Java 25 & Spring Boot 4.1"
published: false
description: "How we replaced WebFlux Mono/Flux chains with Java 25 Virtual Threads, JEP 505 StructuredTaskScope, ScopedValue, and Spring Boot 4.1.2."
tags: java, springboot, performance, backend
series: "23k RPS Fintech Engine on Java 25 & Spring Boot 4"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

For the better part of a decade, high-throughput Java fintech teams faced an uncomfortable Faustian bargain: accept ~400 concurrent requests per pod on blocking Servlet thread pools, or rewrite your entire domain in reactive `Mono`/`Flux` pipelines—sacrificing readable stack traces, `try/catch` blocks, and onboarding velocity along the way.

With **Java 25 LTS** (`OpenJDK 25.0.3+`) and **Spring Boot 4.1.2** (Spring Framework 7 + Jackson 3), that tradeoff is officially dead.

In [**Project Ariel**](https://github.com/linhtch90/ariel-system)—our open-source, cloud-native payment ingestion, fraud scoring, ACID ledger, and polyglot analytics engine—we deleted every trace of reactive boilerplate. Running pure imperative Java on Virtual Threads and **Generational ZGC (`-XX:+UseZGC`)**, our 10,000-transaction concurrent fast-path benchmark sustains:

- **Throughput**: **`21,186 – 23,500+ RPS`** on a single JVM process
- **Median Latency (`P50`)**: **`0.6 ms`**
- **Tail Latency (`P99`)**: **`13.6 ms`** (comfortably inside our `<15ms P99` SLO)
- **Zero `ThreadLocal` leaks** and **zero orphaned background threads**

{% github linhtch90/ariel-system %}

Here is an engineering tour of the exact Java 25 and Spring Boot 4.1.2 primitives powering that fast path—and the migration traps we hit getting them into production.

---

## 1. The Runtime Foundation: Virtual Threads + Generational ZGC in Java 25

Every microservice in Project Ariel enables Virtual Threads in `application.yml` (`spring.threads.virtual.enabled=true`) and inherits our centralized Gradle 9.5 toolchain convention in [`ariel.java25-conventions.gradle`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.java25-conventions.gradle):

```groovy
java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

tasks.withType(JavaCompile).configureEach {
    options.encoding = 'UTF-8'
    options.compilerArgs.addAll(['-parameters', '--enable-preview'])
}

tasks.withType(Test).configureEach {
    useJUnitPlatform()
    jvmArgs('--enable-preview', '-XX:+UseZGC')
}
```

Two subtle details matter at 23k RPS:
1. **Generational ZGC is now the default mode of ZGC**: In JDK 21, you had to pass `-XX:+UseZGC -XX:+ZGenerational`. In JDK 24/25, the `-XX:+ZGenerational` flag was removed because ZGC is *always* generational—passing the legacy flag actually aborts JVM startup. With `-XX:+UseZGC`, short-lived request DTOs and JSON buffers are collected in young-generation cycles with sub-millisecond pauses.
2. **Unmounting without pooling**: When a Virtual Thread blocks on `RestClient`, `JdbcTemplate`, or Lettuce/Redis socket I/O, the JVM unmounts its continuation from the carrier platform thread in nanoseconds. We **never** pool Virtual Threads; instead, we bound downstream pressure using Resilience4j `SemaphoreBulkhead` and cap HikariCP at `25` physical PostgreSQL connections.

![Project Ariel End-to-End Architecture](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png)

---

## 2. Replacing `ThreadLocal` with JEP 506 `ScopedValue<RequestContext>`

When a single pod spawns tens of thousands of Virtual Threads per second, `ThreadLocal` becomes an anti-pattern:
- **Mutability**: Any helper method deep in the call stack can mutate or clear shared state.
- **Leak risk**: Forgetting `remove()` in a `finally` block leaks tenant headers across pooled threads.
- **Allocation overhead**: `InheritableThreadLocal` copies internal hash maps every time a child thread forks.

Java 25 finalizes **`ScopedValue` (JEP 506)**. In [`RequestContextHolder.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-common-domain/src/main/java/io/ariel/common/context/RequestContextHolder.java), we declare a single immutable carrier for `X-Correlation-Id`, `X-Tenant-Id`, and `Idempotency-Key`:

```java
public final class RequestContextHolder {

    public static final ScopedValue<RequestContext> CONTEXT = ScopedValue.newInstance();

    public static final String HEADER_CORRELATION_ID = "X-Correlation-Id";
    public static final String HEADER_TENANT_ID = "X-Tenant-Id";
    public static final String HEADER_IDEMPOTENCY_KEY = "Idempotency-Key";

    public static RequestContext current() {
        return CONTEXT.isBound() ? CONTEXT.get() : RequestContext.systemDefault();
    }

    public static <T> T callWith(RequestContext context, Callable<T> action) throws Exception {
        return ScopedValue.where(CONTEXT, context).call(action::call);
    }
}
```

At the Servlet perimeter, [`ScopedValueCorrelationFilter.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ScopedValueCorrelationFilter.java) binds the `RequestContext` for the exact lexical lifetime of `filterChain.doFilter(...)`:

```java
RequestContext context = new RequestContext(correlationId, tenantId, idempotencyKey, Instant.now());

ScopedValue.where(RequestContextHolder.CONTEXT, context).call(() -> {
    filterChain.doFilter(request, response);
    return null;
});
```

The moment `call(...)` exits—normally or via an exception—the binding vanishes automatically. Better yet, every child Virtual Thread forked inside a `StructuredTaskScope` inherits `RequestContextHolder.CONTEXT` via **zero-copy pointer sharing**.

---

## 3. Sub-5ms Fraud Fan-Out with JEP 505 `StructuredTaskScope`

Every payment entering `ariel-risk-engine` must pass three independent checks before touching the ledger:
1. **Account Velocity** (Redis L2 atomic counter with `DoubleAdder` fallback)
2. **Tenant Rule Graph** (`TwoTierNearCache` L1 Caffeine `<100µs` + L2 Redis `<1ms`)
3. **Device & Region Anomaly Heuristics**

Running them sequentially wastes precious milliseconds; gluing them together with `CompletableFuture.allOf(...)` fails to cancel sibling I/O tasks cleanly when one check fails or exceeds our `50ms` hop budget.

In [`ParallelRiskEvaluationService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-risk-engine/src/main/java/io/ariel/risk/service/ParallelRiskEvaluationService.java), Java 25's **`StructuredTaskScope` (JEP 505)** turns concurrent fan-out/fan-in with strict deadline cancellation into 20 lines of linear code:

```java
public RiskDecision evaluate(RiskEvaluationRequest request) {
    long startNanos = System.nanoTime();

    try (var scope = StructuredTaskScope.open(
            StructuredTaskScope.Joiner.<Double>awaitAllSuccessfulOrThrow(),
            cf -> cf.withName("risk-evaluation-scope")
                    .withTimeout(Duration.ofMillis(deadlineMillis)))) {

        var velocityTask = scope.fork(() -> evaluateAccountVelocity(request));
        var ruleTask     = scope.fork(() -> evaluateTenantRules(request));
        var anomalyTask  = scope.fork(() -> evaluateAnomalyHeuristics(request));

        scope.join();

        double combinedScore = Math.min(1.0,
                (velocityTask.get() * 0.35) + (ruleTask.get() * 0.35) + (anomalyTask.get() * 0.30)
        );
        long elapsedMicros = Duration.ofNanos(System.nanoTime() - startNanos).toNanos() / 1_000L;

        if (request.amount().compareTo(HARD_LIMIT) > 0 || combinedScore >= 0.85) {
            return new RiskDecision.Rejected(
                    combinedScore, "HIGH_RISK_THRESHOLD_EXCEEDED",
                    "Transaction blocked by real-time risk policy", elapsedMicros);
        }
        if (request.amount().compareTo(REVIEW_THRESHOLD) > 0 || combinedScore >= 0.55) {
            return new RiskDecision.ManualReviewRequired(
                    combinedScore, "TIER_2_COMPLIANCE_QUEUE",
                    "Amount or risk score exceeds automated fast-lane threshold", elapsedMicros);
        }
        return new RiskDecision.Approved(combinedScore, "FAST_LANE", elapsedMicros);
    } catch (Exception e) {
        long elapsedMicros = Duration.ofNanos(System.nanoTime() - startNanos).toNanos() / 1_000L;
        return new RiskDecision.ManualReviewRequired(
                0.65, "DEGRADED_FALLBACK_QUEUE", "Fallback triggered: " + e.getMessage(), elapsedMicros);
    }
}
```

If Redis hangs for `400ms` during a network brownout while `deadlineMillis` is `25ms`, the scope interrupts all three Virtual Threads at `25ms`, awaits their termination before exiting `try-with-resources` (preventing runaway thread leaks), and degrades cleanly to `ManualReviewRequired`.

> **Production War Story: JEP 505 Deleted `new ShutdownOnFailure()` in Java 25**
> Most tutorials and LLM code completions still generate Java 21's preview syntax: `try (var scope = new StructuredTaskScope.ShutdownOnFailure())` followed by `scope.throwIfFailed()` and `task.resultNow()`. **That code will not compile on Java 25.** JEP 505 redesigned the API around the static factory `StructuredTaskScope.open(Joiner, configFunction)`. Pluggable `Joiner` policies—such as `Joiner.awaitAllSuccessfulOrThrow()`—now own short-circuiting and result aggregation, `cf -> cf.withTimeout(...)` configures deadlines declaratively, and `Subtask.get()` replaces `resultNow()` after `scope.join()`.

---

## 4. Spring Boot 4.1.2, Jackson 3 & Spring Framework 7 Migration Lessons

Upgrading our 7 microservices to **Spring Boot 4.1.2** unlocked declarative `@HttpExchange` interfaces over Virtual-Thread-backed `RestClient` proxies ([`FastPathClientsConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/client/FastPathClientsConfig.java)), but also surfaced three breaking changes every Spring team should anticipate:

1. **Jackson 3 Namespace & `JsonNode.asString(...)`**:
   Spring Boot 4.1.2 migrates to **Jackson 3**, moving `JsonMapper` and `JsonNode` from `com.fasterxml.jackson.databind.*` to **`tools.jackson.databind.*`** (while keeping `@JsonTypeInfo` and `@JsonSubTypes` in `com.fasterxml.jackson.annotation.*`). Additionally, `JsonNode.asText(defaultValue)` is deprecated—in [`ClickHouseOlapQueryClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-query-service/src/main/java/io/ariel/query/adapter/ClickHouseOlapQueryClient.java), we switched to `row.path("totalVolume").asString("0")` for zero-warning builds.
2. **Spring Framework 7 `HttpHeaders` No Longer Extends `MultiValueMap`**:
   Helper methods like `addIfAbsent` were removed when `HttpHeaders` shed its `MultiValueMap` inheritance. In [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java), our outbound context propagator uses `request.getHeaders().set(...)`:
   ```java
   @Bean
   public ClientHttpRequestInitializer arielContextPropagationInitializer() {
       return request -> {
           var ctx = RequestContextHolder.current();
           request.getHeaders().set(RequestContextHolder.HEADER_CORRELATION_ID, ctx.correlationId());
           request.getHeaders().set(RequestContextHolder.HEADER_TENANT_ID, ctx.tenantId());
           request.getHeaders().set(RequestContextHolder.HEADER_IDEMPOTENCY_KEY, ctx.idempotencyKey());
       };
   }
   ```
3. **Modularized Boot 4 Starters**:
   Monolithic starters were split cleanly (`spring-boot-starter-webmvc`, `spring-boot-starter-restclient`, `spring-boot-starter-flyway`, `spring-boot-starter-opentelemetry`), and `@MockBean` was replaced by `@MockitoBean`.

---

## 5. Reproduce the Benchmark Locally

You don't need Docker, Kafka, or Redis running to verify these numbers. [`HighLoadLatencyBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighLoadLatencyBenchmarkTest.java) warms up Generational ZGC and fires **10,000 concurrent transactions** across `Executors.newVirtualThreadPerTaskExecutor()` through our rate limiter, idempotency barrier, 3-way `StructuredTaskScope` risk engine, and ledger commit pipeline:

```bash
git clone https://github.com/linhtch90/ariel-system.git
cd ariel-system

./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "io.ariel.chaos.HighLoadLatencyBenchmarkTest" \
  --info --rerun-tasks
```

Sample output on OpenJDK 25 with `-XX:+UseZGC`:

```text
=== HIGH-LOAD BENCHMARK RESULTS (10000 Concurrent Virtual Thread Requests) ===
Total Wall Time : 458 ms
Sustained RPS   : 21834 req/sec
Latency P50     : 0.584 ms
Latency P95     : 7.112 ms
Latency P99     : 13.618 ms
```

---

## Series Navigation & Companion Reading

- **Series Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **Next in Series 3**: [Part 2 — Never Double-Charge a Customer: Atomic Redis Lua Idempotency, Sealed Types & Two-Tier Near-Caching](part-02-atomic-lua-idempotency-and-near-cache.md)
- **Upcoming in Series 3**: [Part 3 — Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()`](part-03-zero-dual-writes-outbox-and-stream-gatherers.md) • [Part 4 — Spring Batch 6 on Virtual Threads](part-04-spring-batch-6-virtual-threads-keyset-seek.md) • [Part 5 — Chaos Engineering & Resilience4j](part-05-chaos-engineering-flash-sales-and-resilience4j.md) • [Part 6 — Agentic Engineering in Production](part-06-agentic-engineering-in-production.md)
- **Companion Deep-Dives**:
  - [Series 1, Part 1 — The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 `buildSrc` & AppCDS Docker](../series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md)
  - [Series 2, Part 2 — Engineering a `<15ms P99` Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts](../series-2-cloud-native-blueprint/part-02-latency-budgets-gateways-and-error-contracts.md)
