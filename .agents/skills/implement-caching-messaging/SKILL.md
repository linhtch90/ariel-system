---
name: implement-caching-messaging
description: >-
  Use this skill when implementing or extending multi-tier caching (L1 Caffeine + L2 Redis),
  durable event streaming (Apache Kafka + SKIP LOCKED Transactional Outbox), or polyglot
  ClickHouse / ScyllaDB / Spring Batch persistence in Ariel services.
---

# Skill: Implement Multi-Tier Caching, Durable Messaging & Polyglot Persistence

Use this runbook to work with the caching, outbox/Kafka streaming, ClickHouse/ScyllaDB adapters, and partitioned Spring Batch engine in Project Ariel.

## Part A: Two-Tier Near-Cache & Pub/Sub Coherence (`libs:ariel-cache-starter`)

### Reference Implementations
- [`TwoTierNearCache.java`](../../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java)
- [`NearCacheInvalidationSubscriber.java`](../../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java)
- [`RedisIdempotencyService.java`](../../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java)
- [`ArielCacheAutoConfiguration.java`](../../../libs/ariel-cache-starter/src/main/java/io/ariel/cache/ArielCacheAutoConfiguration.java)

### How to Use in a Microservice
1. Add `implementation project(':libs:ariel-cache-starter')` to `build.gradle`.
2. Inject `TwoTierNearCache` into your service constructor:
   - **Read-Through with Single-Flight Stampede Protection**:
     ```java
     String json = nearCache.getOrLoad("ariel:domain:key:" + id, _ -> loadFromDatabase(id));
     ```
   - **Cluster-Wide Invalidation (L1 Caffeine + L2 Redis + Pub/Sub `ariel:cache:invalidation`)**:
     ```java
     nearCache.invalidateClusterWide("ariel:domain:key:" + id);
     ```
   - **Cross-Pod L1 Eviction**: Set `ariel.cache.pubsub.enabled=true` (`ARIEL_CACHE_PUBSUB_ENABLED=true`) in multi-pod environments so `NearCacheInvalidationSubscriber` listens on a Virtual-Thread `RedisMessageListenerContainer` (kept `false` by default so offline `@SpringBootTest` contexts never hang on `localhost:6379`).
3. **Idempotency Barrier**:
   - Inject `RedisIdempotencyService` and call `tryAcquire(tenantId, idempotencyKey, Duration.ofSeconds(60))`.
   - Handle `sealed interface IdempotencyStatus` (`Acquired`, `Completed`, `ConcurrentInProgress`) via an exhaustive Java 25 `switch`, and call `releaseOnFailure(lockKey)` on exceptions.

## Part B: `SKIP LOCKED` Transactional Outbox & Kafka Streaming (`libs:ariel-outbox-starter`)

### Reference Implementations
- [`TransactionalOutboxPublisher.java`](../../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java)
- [`OutboxEventRepository.java`](../../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxEventRepository.java)
- [`OutboxRelayWorker.java`](../../../libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java)
- [`ValidatedTransactionStreamProcessor.java`](../../../services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java)

### Rules & Best Practices
1. **Zero Dual-Write Guarantee (`Propagation.MANDATORY` + `FOR UPDATE SKIP LOCKED`)**:
   - Never call `kafkaTemplate.send(...)` directly inside a `@Transactional` business method.
   - Stage events via `outboxPublisher.stageEvent(...)` inside your active `@Transactional` method.
   - `OutboxRelayWorker` claims non-competing batches via `lockNextUnpublishedBatch(Pageable)` (`PESSIMISTIC_WRITE` + `jakarta.persistence.lock.timeout = -2`) and awaits `sendFuture.get(...)` broker ISR acknowledgment before calling `event.markPublished(now)`.
2. **Stream Micro-Batching & DLQ Isolation**:
   - Partition incoming stream batches via `Stream.gather(Gatherers.windowFixed(100))`, fan out sink writes in parallel via `StructuredTaskScope.open(...)`, and isolate malformed poison pills into `ariel.dlq`.

## Part C: Polyglot ClickHouse / ScyllaDB Adapters & Keyset Batching

- **ClickHouse (`ariel.clickhouse.enabled=true`)**:
  - Write micro-batches via [`ClickHouseHttpSinkClient.java`](../../../services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java) (`JSONEachRow` NDJSON into `MergeTree`).
  - Query OLAP aggregations via [`ClickHouseOlapQueryClient.java`](../../../services/ariel-query-service/src/main/java/io/ariel/query/adapter/ClickHouseOlapQueryClient.java) using ClickHouse `{tenantId:String}` HTTP parameter binding (never string concatenation).
- **ScyllaDB / Cassandra (`ariel.scylla.enabled=true`)**:
  - Depend on `org.springframework.data:spring-data-cassandra` (not `spring-boot-starter-data-cassandra`) so `CqlSession` only initializes when `ariel.scylla.enabled=true`.
  - Group writes strictly by `(tenant_id, bucket_day)` inside single-partition `BatchType.UNLOGGED` statements ([`ScyllaCqlTelemetrySinkClient.java`](../../../services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java)).
- **Partitioned Spring Batch (`services:ariel-batch-processor`)**:
  - Always use $O(1)$ Keyset Seek pagination ([`KeysetStagingItemReader.java`](../../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java)) and `PROPAGATION_REQUIRES_NEW` inside [`BatchDeadLetterSkipListener.java`](../../../services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java).
