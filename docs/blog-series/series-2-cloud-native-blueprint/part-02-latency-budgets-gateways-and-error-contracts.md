---
title: "Engineering a <15ms P99 Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts"
published: false
description: "How to budget milliseconds across distributed hops, propagate correlation context, and standardize RFC 9457 ProblemDetail errors."
tags: microservices, systemdesign, api, performance
series: "Beyond CRUD Microservices: Cloud-Native Blueprint"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

When a product spec demands **`<15ms P99` latency** for a live payment authorization, optimism is not an architecture. You cannot chain six sequential microservice calls, query three uncached databases, pause 12 milliseconds for garbage collection, and hope your tail latency magically stays under 15ms.

Tail latency is governed by **network and storage physics**—and amplified exponentially by fan-out. If a single request touches 5 sequential services that each exhibit a 99th-percentile hiccup 1% of the time, **nearly 5% of your users ($1 - 0.99^5 = 4.9\%$)** experience degraded P99 latency. Regardless of whether your services are written in Go, Rust, TypeScript, C#, or Java, hitting sub-15ms P99 in a distributed system requires four deliberate disciplines: **explicit millisecond budgeting, single-round-trip perimeter shielding, zero-leak context & deadline propagation, and machine-readable error contracts**.

In Part 2 of *Beyond CRUD Microservices*, we dissect the live synchronous fast path of [**Project Ariel**](https://github.com/linhtch90/ariel-system)—benchmarked at **23,500+ RPS and ~13.6ms P99**—from the moment a packet hits `:8080` to the final ACID ledger commit on `:8083`.

{% github linhtch90/ariel-system %}

---

## 1. Accounting for Every Millisecond: The `<15ms P99` Budget

Before writing a single endpoint, treat latency exactly like a cloud infrastructure bill: allocate a hard ceiling to every hop, parallelize independent checks, and push everything non-essential off the synchronous path.

![Project Ariel Synchronous & Asynchronous Data Flow](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png)

Here is the exact synchronous P99 budget from [Ariel's System Design & ADR Guide](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/05-system-design-architecture-and-adrs.md):

```text
Total Synchronous P99 Ceiling: 15.0 ms  (Verified Benchmark: ~13.6 ms P99)
├── 1. Edge Gateway (:8080) — TLS + Atomic Redis Lua Token Bucket ...... 1.2 ms
├── 2. Gateway -> Ingestion (:8081) HTTP/2 Hop ......................... 0.8 ms
├── 3. Ingestion Idempotency Lock (L1 Caffeine <100µs / L2 Redis Lua) .. 0.9 ms
├── 4. Risk Engine (:8082) — Parallel Fan-Out + Deadline Scope ......... 4.5 ms
│      ├── Subtask A: Redis L2 Rolling Velocity Counter .... (1.2 ms) ┐
│      ├── Subtask B: L1 Caffeine Tenant Rule Graph ........ (0.1 ms) ├─ Concurrent!
│      └── Subtask C: Heuristic Device/Region Scorer ....... (0.3 ms) ┘  Max ≈ 1.5ms + hop
├── 5. Ledger Service (:8083) — Single-TX Balance + Entry + Outbox ..... 5.8 ms
├── 6. Cache 24h Receipt & Emit HTTP 202 Accepted ...................... 1.0 ms
└── 7. Generational ZGC (<0.5ms pause) & OS Scheduler Headroom ......... 0.8 ms
                                                                       --------
                                                        Budgeted Sum =  14.2 ms
```

Notice two architectural non-negotiables baked into this math:
1. **Idempotent Replays Short-Circuit at Step 3 (`<1ms`)**: If a mobile client retries inside a subway tunnel with the same `Idempotency-Key`, `:8081` returns the cached `TransactionReceipt` (`HTTP 200 OK`, `idempotentReplay: true`) without ever waking up Risk (`:8082`) or PostgreSQL (`:8083`).
2. **Zero Analytical Writes on the Fast Path**: Writing synchronously to ClickHouse, ScyllaDB, and Kafka during Step 5 would inflate P99 to `60–150ms`. Instead, Step 5 stages an `OutboxEventEntity` inside the *same* `5.8ms` PostgreSQL transaction and returns immediately.

---

## 2. Sub-Millisecond Perimeter Shielding at the Edge Gateway (`:8080`)

In multi-tenant B2B2C platforms, a single misconfigured partner retry loop ("noisy neighbor") can starve connection pools for every healthy merchant. Naive rate limiters execute `GET` followed by `INCR` and `EXPIRE` across three separate Redis network round-trips—burning `2.5ms` of budget and introducing race conditions under burst concurrency.

In [`RedisTokenBucketRateLimiter`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java), `ariel-edge-gateway` collapses quota inspection, atomic increment, and window expiration into **one server-side Redis Lua script (`<0.5ms`)**, paired with an automatic per-pod in-memory fallback if Redis suffers a network partition:

```lua
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local window_sec = tonumber(ARGV[2])
local current = tonumber(redis.call('GET', key) or "0")
if current + 1 > capacity then
    return -1
end
current = redis.call('INCR', key)
if current == 1 then
    redis.call('EXPIRE', key, window_sec)
end
return capacity - current
```

Every permitted response carries `X-RateLimit-Remaining`, while abusive surges are shed at the perimeter in `<0.5ms` with `HTTP 429 Too Many Requests`—before a single byte reaches internal services.

Inside [`EdgeGatewayController`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/web/EdgeGatewayController.java) and [`DownstreamClientsConfig`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/client/DownstreamClientsConfig.java), permitted requests route over declarative HTTP/2 `@HttpExchange` interfaces wrapped in per-service Resilience4j circuit breakers, returning `202 Accepted` on fresh commits and `200 OK` on `<1ms` idempotent replays:

```java
@PostMapping("/transactions")
public ResponseEntity<TransactionReceipt> routeTransaction(@Valid @RequestBody TransactionCommand command) {
    String tenantId = RequestContextHolder.current().tenantId();
    long remaining = rateLimiter.checkAndConsumeToken(tenantId);

    TransactionReceipt receipt = ingestionCircuitBreaker.executeSupplier(
            () -> ingestionClient.submitTransaction(command)
    );

    HttpStatus status = receipt.idempotentReplay() ? HttpStatus.OK : HttpStatus.ACCEPTED;
    return ResponseEntity.status(status)
            .header("X-RateLimit-Remaining", String.valueOf(remaining))
            .body(receipt);
}
```

---

## 3. Parallel Fan-Out & Strict Hop Deadlines (`:8082`)

Sequential I/O is the silent killer of microservice latency. Plus, unbounded timeouts turn minor downstream hiccups into cascading outages.

> **Production War Story:** Early in my career, an order-orchestration service used a library-default `30,000ms` HTTP socket timeout when calling a fraud-scoring microservice. When a noisy cloud neighbor slowed the fraud database from `3ms` to `4,000ms`, caller threads piled up waiting on sockets, exhausting connection pools across 18 gateway pods in nine seconds. Even healthy read-only endpoints went dark. **A timeout longer than your caller's SLA is indistinguishable from no timeout at all.**

In [`ParallelRiskEvaluationService`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-risk-engine/src/main/java/io/ariel/risk/service/ParallelRiskEvaluationService.java), Ariel enforces two patterns every polyglot architect should adopt (equivalent to Go's `errgroup.WithContext` + `context.WithTimeout` or Rust's `tokio::time::timeout` + `try_join!`):

1. **Parallel Subtask Fan-Out**: Velocity (Redis L2), tenant compliance tier (`TwoTierNearCache` L1 Caffeine), and device/region anomaly heuristics run concurrently rather than sequentially.
2. **Deadline Cancellation + Safe Domain Degradation**: `StructuredTaskScope.open(..., cf -> cf.withTimeout(...))` enforces a hard deadline (`ariel.risk.deadline-ms`). If any subtask stalls, sibling virtual threads are cancelled immediately and the engine degrades safely to `RiskDecision.ManualReviewRequired` (`TIMEOUT_FALLBACK_QUEUE`)—protecting ledger integrity without hanging the caller:

```java
try (var scope = StructuredTaskScope.open(
        StructuredTaskScope.Joiner.<Double>awaitAllSuccessfulOrThrow(),
        cf -> cf.withName("risk-evaluation-scope")
                .withTimeout(Duration.ofMillis(deadlineMillis)))) {

    var velocityTask = scope.fork(() -> evaluateAccountVelocity(request));
    var ruleTask     = scope.fork(() -> evaluateTenantRules(request));
    var anomalyTask  = scope.fork(() -> evaluateAnomalyHeuristics(request));

    scope.join();

    double combinedScore = Math.min(1.0,
            (velocityTask.get() * 0.35) + (ruleTask.get() * 0.35) + (anomalyTask.get() * 0.30));
    // ... return Approved, ManualReviewRequired, or Rejected
} catch (Exception e) {
    return new RiskDecision.ManualReviewRequired(
            0.65, "DEGRADED_FALLBACK_QUEUE", "Fallback triggered: " + e.getMessage(), elapsedMicros);
}
```

Upstream in [`IngestionOrchestrationUseCase`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java), outbound calls to `:8082` are additionally wrapped in a Micrometer-instrumented **Resilience4j `SemaphoreBulkhead` + `CircuitBreaker`** so a completely dead downstream trips `OPEN` and fails fast in microseconds.

---

## 4. Zero-Leak Context Propagation Across Hops & Threads

Debugging a distributed `14ms` failure without unified correlation headers is guesswork. Every request entering Ariel carries three canonical headers managed by [`libs/ariel-observability-starter`](https://github.com/linhtch90/ariel-system/tree/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability):

1. `X-Correlation-Id` — End-to-end distributed trace identifier (auto-generated UUID at the edge if omitted).
2. `X-Tenant-Id` — Multi-tenant isolation key partitioning rate limits, caches, velocity counters, and analytics.
3. `Idempotency-Key` — Client-generated command key preventing duplicate balance mutations.

Traditional JVM apps stored these in mutable `ThreadLocal` maps—which leak memory when pooled threads aren't cleaned up and incur copying overhead across child threads. Ariel binds an immutable `RequestContext` record into a **Java 25 `ScopedValue`** inside [`ScopedValueCorrelationFilter`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ScopedValueCorrelationFilter.java) (inbound) and forwards all three headers automatically on every declarative `@HttpExchange` call via [`ArielObservabilityAutoConfiguration`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) (outbound):

```java
// Inbound Servlet Filter: immutable ScopedValue binding (auto-inherited by StructuredTaskScope children!)
ScopedValue.where(RequestContextHolder.CONTEXT, context).call(() -> {
    filterChain.doFilter(request, response);
    return null;
});

// Outbound RestClient Initializer: zero manual header passing in business code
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

---

## 5. Killing Ad-Hoc Error JSON with RFC 9457 `ProblemDetail`

Nothing frustrates API consumers and SDK authors more than receiving `{"error": "bad request"}` from one microservice, `{"msg": "limit", "code": 429}` from the gateway, and an HTML stack trace on a `503`.

Ariel standardizes every non-2xx outcome across all 7 services on **IETF RFC 9457 (`application/problem+json`)** via [`GlobalProblemDetailExceptionHandler`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java), automatically enriching every error payload with `correlationId`, `tenantId`, and `timestamp` directly from `RequestContextHolder.current()`:

```java
@RestControllerAdvice
public class GlobalProblemDetailExceptionHandler {

    @ExceptionHandler(ArielBusinessException.class)
    public ProblemDetail handleBusinessException(ArielBusinessException ex) {
        ProblemDetail detail = ProblemDetail.forStatusAndDetail(ex.getStatus(), ex.getMessage());
        detail.setTitle(ex.getErrorCode());
        detail.setType(URI.create("https://ariel.io/errors/" + ex.getErrorCode().toLowerCase()));
        enrichWithContext(detail);
        return detail;
    }

    @ExceptionHandler(CallNotPermittedException.class)
    public ProblemDetail handleCircuitBreakerOpen(CallNotPermittedException ex) {
        ProblemDetail detail = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE,
                "Downstream service circuit breaker is OPEN: " + ex.getCausingCircuitBreakerName());
        detail.setTitle("CIRCUIT_BREAKER_OPEN");
        detail.setType(URI.create("https://ariel.io/errors/circuit-breaker-open"));
        enrichWithContext(detail);
        return detail;
    }

    private void enrichWithContext(ProblemDetail detail) {
        var ctx = RequestContextHolder.current();
        detail.setProperty("correlationId", ctx.correlationId());
        detail.setProperty("tenantId", ctx.tenantId());
        detail.setProperty("timestamp", Instant.now().toString());
    }
}
```

| HTTP Status | Canonical `title` | Triggering Architectural Condition | Recommended Client SDK Action |
| :---: | :--- | :--- | :--- |
| **`400`** | `VALIDATION_FAILED` | Bean validation failure (`amount < 0.01`, blank `accountId`) | Fix payload; **never retry** |
| **`409`** | `DUPLICATE_IN_FLIGHT_REQUEST` | Concurrent duplicate request holding active `__IN_PROGRESS__` Lua lock | Back off `50–150ms` and poll/retry same `Idempotency-Key` |
| **`422`** | `RISK_REJECTED_*` | Risk score $\ge 0.85$, sanctioned region, or hard limit exceeded | Terminal business rejection; **do not retry** |
| **`429`** | `TENANT_RATE_LIMIT_EXCEEDED` / `RATE_LIMIT_OR_BULKHEAD_EXCEEDED` | Edge Lua token bucket exhausted or `SemaphoreBulkhead` full | Exponential backoff + jitter; keep same `Idempotency-Key` |
| **`503`** | `CIRCUIT_BREAKER_OPEN` | Resilience4j tripped `OPEN` protecting a degraded downstream | Retry safely with backoff using the **same `Idempotency-Key`** |

Here is the exact wire payload returned on an `HTTP 422` fraud block:

```json
{
  "type": "https://ariel.io/errors/risk_rejected_high_risk_threshold_exceeded",
  "title": "RISK_REJECTED_HIGH_RISK_THRESHOLD_EXCEEDED",
  "status": 422,
  "detail": "Transaction blocked by real-time risk policy",
  "instance": "/api/v1/transactions",
  "correlationId": "8f3d9a12-4c71-4e9a-b822-91f88e4c102a",
  "tenantId": "tenant-acme",
  "timestamp": "2026-12-06T12:00:01.418Z"
}
```

---

## Verify It Yourself

Run the offline gateway rate-limiting, `ScopedValue` correlation, and RFC 9457 `ProblemDetail` integration tests in seconds:

```bash
# 1. Verify ScopedValue header propagation & RFC 9457 ProblemDetail responses (400/422/429/503):
./gradlew :libs:ariel-observability-starter:test

# 2. Verify Edge Gateway routing, X-RateLimit-Remaining headers & 429 noisy-neighbor shielding:
./gradlew :services:ariel-edge-gateway:test
```

---

## Series Navigation & Companion Reading

- **Previous**: [Part 1 — Why 80% of Microservices Become Distributed Monoliths](./part-01-bounded-contexts-and-monorepo-governance.md)
- **Current**: **Part 2 — Engineering a `<15ms P99` Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts**
- **Next**: [Part 3 — Practical CQRS & Polyglot Persistence: Separating OLTP Ledgers, OLAP Analytics, Streaming & Cutoff Batch](./part-03-practical-cqrs-and-polyglot-persistence.md)
- **Upcoming in Series 2**:
  - [Part 4 — Distributed Reliability Without 2-Phase Commit](./part-04-distributed-reliability-without-2pc.md)
  - [Part 5 — The 5-Layer Zero-Docker Testing Pyramid](./part-05-five-layer-zero-docker-testing-pyramid.md)
  - [Part 6 — Day-2 Kubernetes Engineering, AppCDS & HPA vs. KEDA](./part-06-day2-kubernetes-appcds-and-autoscaling.md)
- **Companion Deep-Dives Across Sister Series**:
  - [Series 1, Part 2 — The Sub-Millisecond Memory Layer: Caffeine (L1) & Redis 8 / Valkey (L2, Lua & Pub/Sub)](../series-1-anatomy-of-the-stack/part-02-sub-millisecond-edge-and-memory-layer.md)
  - [Series 3, Part 1 — Farewell Reactive Boilerplate: Hitting 23,500 RPS & 13.6ms P99 with Java 25 & Spring Boot 4.1](../series-3-java25-and-springboot4/part-01-farewell-reactive-23k-rps-java25.md)
