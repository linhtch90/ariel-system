---
title: "The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey (L2, Lua & Pub/Sub) Work as One"
published: false
description: "Combining <100us L1 Caffeine, <1ms L2 Valkey 8, atomic Lua rate-limiting & idempotency scripts, single-flight coalescing, and Pub/Sub eviction."
tags: architecture, redis, caching, performance
series: "Anatomy of a Modern Fintech Stack"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

At `23,500+ RPS`, even a "fast" `0.8ms` Redis round-trip becomes a tax you cannot afford to pay four times per request—and under a network retry storm or hot-tenant flash sale, naive `GET`-then-`SET` cache logic opens race windows wide enough to double-charge a customer or stampede your database.

In **Project Ariel**, our `<15ms P99` latency SLO (`13.6ms` benchmarked) relies on treating **in-JVM memory (Caffeine `3.2.0`)** and **distributed memory (Valkey / Redis `8.0`)** not as separate caches, but as a **single coherent memory fabric**.

{% github linhtch90/ariel-system %}

In **Part 2** of *Anatomy of a Modern Fintech Stack*, we trace how Edge rate-limiting, Ingestion idempotency locks, single-flight read coalescing, and cluster-wide cache invalidation wire together across pods.

### At-a-Glance: The Memory & Edge Connection Matrix

| Component | Source File | Backing Primitive | Latency & Failure Contract |
| :--- | :--- | :--- | :--- |
| **Edge Rate Limiter** | [`RedisTokenBucketRateLimiter.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java) | Lua `GET`/`INCR`/`EXPIRE` + `ConcurrentHashMap` fallback | `<0.5ms`; returns `429` (`TENANT_RATE_LIMIT_EXCEEDED`) |
| **Idempotency Barrier** | [`RedisIdempotencyService.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java) | Near-Cache check + Lua `SET ... PX` lock | Zero double-charges (`200` replay vs `409` in-flight) |
| **Two-Tier Near-Cache** | [`TwoTierNearCache.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java) | L1 Caffeine (`50k` keys, `30s`) + L2 Valkey (`24h`) | `<100µs` L1 hit + `CompletableFuture` single-flight |
| **Cluster Coherence** | [`NearCacheInvalidationSubscriber.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java) | Redis Pub/Sub `ariel:cache:invalidation` on Virtual Threads | Instant L1 eviction across all scaled replicas |

![Project Ariel Data Flow Sequence](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png)

---

## Why These Tools (And Not the Alternatives)

1. **L1 Caffeine + L2 Valkey 8 over L2-Only Redis**: Querying Redis on every read of hot tenant risk rules, analytics summaries, or replayed idempotency keys saturates NICs and serialization CPU. Putting a `50,000`-entry Caffeine cache (`<100µs`, zero network, zero socket contention) in front of Valkey (`valkey/valkey:8.0-alpine` configured with `--appendonly yes --maxmemory 512mb --maxmemory-policy allkeys-lru` in [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml)) absorbs 95%+ of hot-key traffic inside the JVM heap.
2. **Server-Side Redis Lua Scripts over Multi-Roundtrip `WATCH`/`MULTI` or Redlock**: Check-then-act logic across network hops suffers high contention aborts under burst load. Because Valkey/Redis executes Lua scripts atomically on the command path, both our per-tenant token bucket and our three-state idempotency barrier execute in a **single atomic network hop** with zero race conditions.
3. **Explicit `CompletableFuture` Single-Flight + Pub/Sub over Heavy Distributed Data Grids (Hazelcast/Ignite)**: Embedded clustering meshes complicate Kubernetes pod lifecycles and split-brain recovery. A lightweight `ConcurrentHashMap<String, CompletableFuture<String>>` coalescer plus a 30-line Redis Pub/Sub invalidation listener gives us deterministic cluster coherence without JVM mesh overhead.

---

## Deep Wiring 1: Atomic Lua Guards at the Edge & Ingestion Boundary

Every inbound request passes through two server-side Lua scripts before touching PostgreSQL:

```text
Client POST /api/v1/transactions (X-Tenant-Id, Idempotency-Key)
   │
   ▼ [1] ariel-edge-gateway (:8080) ──► RedisTokenBucketRateLimiter (Lua: ariel:ratelimit:<tenant>:<sec>)
   │                                       ├── Over 5,000 req/s? ──► HTTP 429 ProblemDetail
   │                                       └── Allowed? Sets X-RateLimit-Remaining header
   ▼ [2] ariel-ingestion-service (:8081) ──► RedisIdempotencyService (Key: ariel:idemp:<tenant>:<idemKey>)
                                           ├── Near-Cache / Redis JSON hit ──► HTTP 200 Replay
                                           ├── "__IN_PROGRESS__" marker   ──► HTTP 409 Conflict
                                           └── "ACQUIRED" (SET PX lock)   ──► Proceed to Risk + Ledger
```

At the Edge Gateway (`:8080`), [`RedisTokenBucketRateLimiter.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java) enforces per-tenant burst quotas (`5,000` RPS default) inside a single Lua script—and if Redis itself goes dark during a datacenter fault, seamlessly degrades to an in-memory `ConcurrentHashMap<String, AtomicInteger>` per pod:

```java
private static final DefaultRedisScript<Long> TOKEN_BUCKET_LUA = new DefaultRedisScript<>(
        """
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
        """,
        Long.class
);
```

One hop deeper at Ingestion (`:8081`), [`RedisIdempotencyService.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java) models deduplication as a Java 25 `sealed interface` (`Acquired`, `Completed`, `ConcurrentInProgress`). It checks `TwoTierNearCache` first (`<100µs` for completed replays), and on a miss executes an atomic `ACQUIRE_LOCK_SCRIPT`:

```java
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

When the ledger commits, `markCompleted(...)` overwrites `"__IN_PROGRESS__"` with the serialized receipt JSON in both L1 and L2; if downstream risk/ledger fails, `releaseOnFailure(...)` calls `nearCache.invalidateClusterWide(namespacedKey)` so safe client retries succeed immediately:

```java
public IdempotencyStatus tryAcquire(String tenantId, String idempotencyKey, Duration lockTimeout) {
    String key = "ariel:idemp:" + tenantId + ":" + idempotencyKey;

    // 1. Fast check in L1/L2 Near-Cache for already completed response
    Optional<String> existing = nearCache.getIfPresent(key);
    if (existing.isPresent() && !IN_PROGRESS_MARKER.equals(existing.get())) {
        return new IdempotencyStatus.Completed(existing.get());
    }

    // 2. Atomic Redis Lua lock acquisition
    if (redisTemplate != null) {
        try {
            String result = redisTemplate.execute(
                    ACQUIRE_LOCK_SCRIPT,
                    List.of(key),
                    IN_PROGRESS_MARKER,
                    String.valueOf(lockTimeout.toMillis())
            );
            if ("ACQUIRED".equals(result)) {
                return new IdempotencyStatus.Acquired(key);
            }
            if (IN_PROGRESS_MARKER.equals(result)) {
                return new IdempotencyStatus.ConcurrentInProgress(key);
            }
            if (result != null) {
                nearCache.put(key, result);
                return new IdempotencyStatus.Completed(result);
            }
        } catch (Exception e) {
            log.warn("Redis idempotency check degraded, using local lock fallback for key={}: {}", key, e.getMessage());
        }
    }
    // 3. Resilient local fallback if Redis is unreachable in local/dev mode ...
```

---

## Deep Wiring 2: `TwoTierNearCache` Single-Flight Coalescing & Pub/Sub Eviction

What happens when a cold analytics key expires across 20 query pods at the exact millisecond 500 dashboard requests arrive? Without stampede protection, all 500 threads miss L1 and hammer Redis and ClickHouse simultaneously.

In [`TwoTierNearCache.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java), `getOrLoad(...)` funnels concurrent L1 misses on the same key into a single `CompletableFuture` via `inFlightLoads.computeIfAbsent(...)`, while mutations broadcast invalidations over `ariel:cache:invalidation`:

```java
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

public void invalidateClusterWide(String key) {
    l1Cache.invalidate(key);
    if (redisTemplate != null) {
        try {
            redisTemplate.delete(key);
            redisTemplate.convertAndSend(INVALIDATION_CHANNEL, key);
        } catch (Exception e) {
            log.warn("Failed to broadcast cache invalidation for key={}: {}", key, e.getMessage());
        }
    }
}
```

Every sibling pod runs [`NearCacheInvalidationSubscriber.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java) wired by [`ArielCacheAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/ArielCacheAutoConfiguration.java) onto a Java 25 Virtual Thread executor (`vtExecutor.setVirtualThreads(true)`), evicting stale L1 entries within ~1 millisecond of any write in `ariel-stream-processor` or `ariel-batch-processor`:

```java
@Bean
@ConditionalOnBean(RedisConnectionFactory.class)
@ConditionalOnProperty(name = "ariel.cache.pubsub.enabled", havingValue = "true")
@ConditionalOnMissingBean(name = "arielCacheInvalidationListenerContainer")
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

> **Production War Story: Two Subtle Redis Traps in Local & CI Testing**
> 1. **Eager Pub/Sub Sockets Hanging Offline `@SpringBootTest`**: Unconditionally registering `RedisMessageListenerContainer` causes Spring Boot's lifecycle phase to open a persistent `SUBSCRIBE` TCP socket on startup—stalling offline integration tests with reconnect loops when Docker isn't running! Gating the listener behind `@ConditionalOnProperty(name = "ariel.cache.pubsub.enabled", havingValue = "true")` (and enabling `ARIEL_CACHE_PUBSUB_ENABLED=true` in Kubernetes manifests) keeps offline test suites blazingly fast (`<3s`).
> 2. **24-Hour TTL Collisions on Developer Laptops**: Because `TwoTierNearCache` sets a `24h` L2 TTL, hardcoded test keys like `"idem-test-1"` passed when offline, but failed with `200 OK` replay statuses on laptops running a live `localhost:6379` Valkey container! Always generate unique per-run keys (`"idem-http-" + UUID.randomUUID()`) in integration tests.

---

## Verify & Run It Yourself

Run the near-cache, token-bucket, and chaos Redis blackout tests directly, or boot Valkey 8 via Docker Compose to inspect live Lua keys:

```bash
# 1. Execute unit & chaos tests for TwoTierNearCache, Lua Rate-Limiting & Redis Blackout Fallback
./gradlew :libs:ariel-cache-starter:test :services:ariel-edge-gateway:test \
  :tests:ariel-load-and-chaos-tests:test --tests "*ChaosFaultInjectionResilienceTest*"

# 2. Optional: Start Valkey 8 locally and submit an idempotent payment via Edge Gateway (:8080)
docker compose up -d redis
curl -i -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: tenant-alpha" \
  -H "Idempotency-Key: pay-$(uuidgen)" \
  -d '{"accountId":"acc-1001","counterpartyId":"merchant-99","amount":125.50,"currency":"USD","region":"US-EAST"}'
```

---

## Series Navigation & Companion Reading

- **Previous in Series 1**: [<- Part 1 — The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 & AppCDS Docker](./part-01-build-and-runtime-backbone.md)
- **Next in Series 1**: [Part 3 — The Durable Financial Spine: Connecting PostgreSQL 17, Flyway, Spring Batch 6 & ZooKeeper-less Kafka KRaft ->](./part-03-durable-spine-postgres-batch-and-kafka.md)
- **Series 2 Companion (System Design)**: [Engineering a `<15ms P99` Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts](../series-2-cloud-native-blueprint/part-02-latency-budgets-gateways-and-error-contracts.md)
- **Series 3 Companion (Java 25 Deep-Dive)**: [Never Double-Charge a Customer: Atomic Redis Lua Idempotency, Sealed Types & Two-Tier Near-Caching](../series-3-java25-and-springboot4/part-02-atomic-lua-idempotency-and-near-cache.md)
