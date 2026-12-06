---
title: "Never Double-Charge a Customer: Atomic Redis Lua Idempotency, Sealed Types & Two-Tier Near-Caching"
published: false
description: "Prevent duplicate charges and cache stampedes at 23k RPS using Redis Lua locks, Java 25 sealed switches, and L1/L2 near-caching."
tags: java, springboot, redis, performance
series: "23k RPS Fintech Engine on Java 25 & Spring Boot 4"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

At **23,500 requests per second**, "unlikely" distributed race conditions happen dozens of times every minute. A mobile checkout client times out on a flaky 5G handoff and retries `POST /api/v1/transactions` with the same `Idempotency-Key` **4 milliseconds** after the original packet arrived. Meanwhile, a popular merchant's risk-rule cache entry expires just as **500 Virtual Threads** hit the ingestion cluster simultaneously.

If your idempotency check relies on a naive `GET` followed by `SET`—or if your cache layer talks exclusively to a remote Redis cluster—you will suffer two classic fintech outages: **double-charged customers** and **thundering-herd cache stampedes**.

In [**Project Ariel**](https://github.com/linhtch90/ariel-system), our Java 25 + Spring Boot 4.1.2 transaction platform keeps fast-path latency at **`0.6ms P50` / `13.6ms P99`** while enforcing strict exactly-once ingestion semantics via [`ariel-cache-starter`](https://github.com/linhtch90/ariel-system/tree/main/libs/ariel-cache-starter):

- **L1 Pod-Local Lookup (Caffeine)**: **`<100 µs`** (zero network hops, zero socket serialization)
- **L2 Cluster Lookup & Lua Lock (Redis 8 / Valkey)**: **`<1 ms`** atomic state across 100+ pods
- **Single-Flight Coalescing**: `1` upstream load per cold key under arbitrary Virtual Thread concurrency
- **Pub/Sub Cluster Coherence**: Immediate L1 eviction across sibling pods over Virtual Threads

{% github linhtch90/ariel-system %}

Let's walk through the exact Lua script, Java 25 `sealed interface` state machine, and `CompletableFuture` single-flight cache implementation behind these numbers.

---

## 1. Atomic `Idempotency-Key` Locking with Redis Lua + Sealed Types

Checking whether an `Idempotency-Key` exists in Java and then setting an `"IN_PROGRESS"` lock in two separate network round-trips creates a classic Time-of-Check to Time-of-Use (TOCTOU) race window: two pods both read `null`, both acquire the lock, and both debit the customer's ledger.

In [`RedisIdempotencyService.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java), we collapse that check-and-lock sequence into a single atomic **Redis Lua script** and model its three possible outcomes as a **Java 25 `sealed interface`**:

```java
public class RedisIdempotencyService {

    private static final String IN_PROGRESS_MARKER = "__IN_PROGRESS__";

    private static final DefaultRedisScript<String> ACQUIRE_LOCK_SCRIPT = new DefaultRedisScript<>(
            """
            local current = redis.call('GET', KEYS[1])
            if current then
                return current
            end
            redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
            return 'ACQUIRED'
            """,
            String.class
    );

    public sealed interface IdempotencyStatus {
        record Acquired(String namespacedKey) implements IdempotencyStatus {}
        record Completed(String cachedJsonPayload) implements IdempotencyStatus {}
        record ConcurrentInProgress(String namespacedKey) implements IdempotencyStatus {}
    }
```

Because Redis executes Lua scripts atomically on its single-threaded command loop, no two pods can ever observe `current == nil` for `ariel:idemp:{tenantId}:{idempotencyKey}` at the same time:

1. **First arrival (`'ACQUIRED'`)**: Sets `__IN_PROGRESS__` with a `60,000ms` `PX` lease (so a hard-crashed pod never bricks a key forever) and returns `IdempotencyStatus.Acquired`.
2. **In-flight duplicate (`'__IN_PROGRESS__'`)**: Returns `IdempotencyStatus.ConcurrentInProgress` so the caller immediately responds with RFC 9457 `HTTP 409 Conflict`.
3. **Completed retry (`cachedJson`)**: Backfills the pod's local near-cache and returns `IdempotencyStatus.Completed` for instant idempotent replay.
4. **Total Redis blackout**: Falls back to `localFallbackLocks.putIfAbsent(...)` so single-pod/dev resilience tests continue operating with zero downtime.

---

## 2. Exhaustive Pattern Matching & Unnamed Variables (`_`) in Java 25

Once `tryAcquire(...)` returns an `IdempotencyStatus`, [`IngestionOrchestrationUseCase.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java) processes both the idempotency barrier and the downstream [`RiskDecision`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-common-domain/src/main/java/io/ariel/common/domain/RiskDecision.java) using **exhaustive `switch` expressions**, **record patterns**, and **unnamed variables (`_`)**:

```java
IdempotencyStatus idempStatus = idempotencyService.tryAcquire(
        ctx.tenantId(), ctx.idempotencyKey(), Duration.ofSeconds(60)
);

return switch (idempStatus) {
    case IdempotencyStatus.Completed(var cachedJson) -> {
        TransactionReceipt cached = jsonMapper.readValue(cachedJson, TransactionReceipt.class);
        yield new TransactionReceipt(
                cached.transactionId(), cached.correlationId(), cached.tenantId(),
                cached.accountId(), cached.amount(), cached.currency(), cached.status(),
                cached.riskScore(), true, // idempotentReplay = true
                Duration.ofNanos(System.nanoTime() - startNanos).toMillis(), cached.processedAt()
        );
    }
    case IdempotencyStatus.ConcurrentInProgress(_) -> throw new ArielBusinessException(
            HttpStatus.CONFLICT,
            "DUPLICATE_IN_FLIGHT_REQUEST",
            "A request with the same Idempotency-Key is currently in progress: " + ctx.idempotencyKey()
    );
    case IdempotencyStatus.Acquired(var lockKey) -> executeProtectedFastPath(command, ctx, lockKey, startNanos);
};
```

And inside `executeProtectedFastPath(...)`, notice how cleanly record deconstruction pairs with `_` for fields irrelevant to a specific branch—and how `catch (RuntimeException e)` releases the lock on business/network failures so legitimate client retries aren't blocked:

```java
TransactionReceipt receipt = switch (decision) {
    case RiskDecision.Approved(var score, _, _) -> commitToLedger(command, ctx, score, startNanos);
    case RiskDecision.ManualReviewRequired(var score, var queue, _, _) -> queueForReview(command, ctx, score, queue, startNanos);
    case RiskDecision.Rejected(_, var reasonCode, var description, _) -> throw new ArielBusinessException(
            HttpStatus.UNPROCESSABLE_ENTITY, "RISK_REJECTED_" + reasonCode, description
    );
};
idempotencyService.markCompleted(lockKey, jsonMapper.writeValueAsString(receipt));
return receipt;
```

Notice there is **no `default:` branch** in either `switch`. If an engineer adds a fourth state to `IdempotencyStatus` or `RiskDecision` six months from now, `javac` immediately breaks compilation at every unhandled call site across the monorepo.

![Scaling, Near-Cache & Resilience Topology](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png)

---

## 3. `TwoTierNearCache`: `<100µs` L1 + `<1ms` L2 + Single-Flight Coalescing

Reading hot tenant risk rules or analytics summaries from Redis on every request still burns `~0.5–1.0ms` of network I/O and saturates NICs at 23k RPS. Conversely, caching solely in pod-local memory causes stale reads across a 50-pod Kubernetes deployment and triggers cache stampedes whenever a TTL expires.

[`TwoTierNearCache.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java) unifies **Caffeine (L1)** and **Redis 8 (L2)** behind a `ConcurrentHashMap<String, CompletableFuture<String>>` single-flight barrier:

```java
public class TwoTierNearCache {

    public static final String INVALIDATION_CHANNEL = "ariel:cache:invalidation";

    private final Cache<String, String> l1Cache;
    private final StringRedisTemplate redisTemplate;
    private final Duration l2Ttl;
    private final ConcurrentHashMap<String, CompletableFuture<String>> inFlightLoads = new ConcurrentHashMap<>();

    public String getOrLoad(String key, Function<String, String> loader) {
        // 1. Check L1 Local Caffeine (<100µs)
        String l1Val = l1Cache.getIfPresent(key);
        if (l1Val != null) {
            return l1Val;
        }

        // 2. Single-flight coalescing to prevent cache stampede on L1 miss
        CompletableFuture<String> future = inFlightLoads.computeIfAbsent(key, k ->
                CompletableFuture.supplyAsync(() -> loadThroughL2(k, loader))
        );

        try {
            return future.join();
        } finally {
            inFlightLoads.remove(key, future);
        }
    }
```

When 500 Virtual Threads miss L1 on `ariel:rules:tenant:vip-1` at the exact same microsecond, `computeIfAbsent` guarantees **only one loader runs `loadThroughL2(...)`** (checking L2 Redis first, then falling back to PostgreSQL/ClickHouse), while the other 499 Virtual Threads park cheaply on `future.join()` and share the populated value.

> **Production War Story: Two-Arg `remove(key, future)` Prevents Poisoned Single-Flight Maps**
> Early prototypes of single-flight caches often clean up inside the async callback or call single-arg `inFlightLoads.remove(key)` without `try/finally`. Both fail under chaos: if `loadThroughL2` throws a transient timeout exception and you forget `finally`, every subsequent caller joins the failed `CompletableFuture` forever! Conversely, calling `remove(key)` unconditionally can accidentally evict a *brand-new* `CompletableFuture` started by a later wave of threads. Wrapping `future.join()` in `try { ... } finally { inFlightLoads.remove(key, future); }` atomically removes **only** the exact future instance that completed or failed.

---

## 4. Cluster-Wide L1 Eviction over Virtual-Thread Redis Pub/Sub

How do we prevent Pod B from serving a stale L1 Caffeine entry for `30s` after Pod A updates a tenant's rule or invalidates a failed idempotency lock?

Whenever `invalidateClusterWide(key)` runs, `TwoTierNearCache` deletes the L2 key and publishes the key name to `ariel:cache:invalidation`:

```java
public void invalidateClusterWide(String key) {
    l1Cache.invalidate(key);
    if (redisTemplate != null) {
        redisTemplate.delete(key);
        redisTemplate.convertAndSend(INVALIDATION_CHANNEL, key);
    }
}
```

In [`ArielCacheAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/ArielCacheAutoConfiguration.java), every pod subscribes [`NearCacheInvalidationSubscriber`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java) using a Virtual-Thread `SimpleAsyncTaskExecutor` gated behind `@ConditionalOnProperty` (so offline `@SpringBootTest` suites never hang waiting for a live `:6379` socket):

```java
@Bean
@ConditionalOnBean(RedisConnectionFactory.class)
@ConditionalOnProperty(name = "ariel.cache.pubsub.enabled", havingValue = "true")
public RedisMessageListenerContainer arielCacheInvalidationListenerContainer(
        RedisConnectionFactory connectionFactory,
        NearCacheInvalidationSubscriber subscriber
) {
    SimpleAsyncTaskExecutor vtExecutor = new SimpleAsyncTaskExecutor("ariel-cache-pubsub-vt-");
    vtExecutor.setVirtualThreads(true);

    RedisMessageListenerContainer container = new RedisMessageListenerContainer();
    container.setConnectionFactory(connectionFactory);
    container.setTaskExecutor(vtExecutor);
    container.addMessageListener(subscriber, new ChannelTopic(TwoTierNearCache.INVALIDATION_CHANNEL));
    return container;
}
```

---

## 5. Reproduce the Stampede, Idempotency & Blackout Tests Locally

Run our unit, ingestion, and Redis-blackout chaos suites directly with Gradle:

```bash
# 1. Verify 20-thread single-flight coalescing, Pub/Sub eviction & Lua idempotency states:
./gradlew :libs:ariel-cache-starter:test :services:ariel-ingestion-service:test --info

# 2. Run Chaos Experiment #3 (Total Redis L2 Cluster Blackout under load):
./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "io.ariel.chaos.ChaosFaultInjectionResilienceTest" --info
```

---

## Series Navigation & Companion Reading

- **Series Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **Previous in Series 3**: [Part 1 — Farewell Reactive Boilerplate: Hitting 23,500 RPS & 13.6ms P99 with Java 25 & Spring Boot 4.1](part-01-farewell-reactive-23k-rps-java25.md)
- **Next in Series 3**: [Part 3 — Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()` to ClickHouse & ScyllaDB](part-03-zero-dual-writes-outbox-and-stream-gatherers.md)
- **Upcoming in Series 3**: [Part 4 — Spring Batch 6 on Virtual Threads](part-04-spring-batch-6-virtual-threads-keyset-seek.md) • [Part 5 — Chaos Engineering & Resilience4j](part-05-chaos-engineering-flash-sales-and-resilience4j.md) • [Part 6 — Agentic Engineering in Production](part-06-agentic-engineering-in-production.md)
- **Companion Deep-Dives**:
  - [Series 1, Part 2 — The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey (L2, Lua & Pub/Sub) Work as One](../series-1-anatomy-of-the-stack/part-02-sub-millisecond-edge-and-memory-layer.md)
  - [Series 2, Part 4 — Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Transactional Outbox & DLQs](../series-2-cloud-native-blueprint/part-04-distributed-reliability-without-2pc.md)
