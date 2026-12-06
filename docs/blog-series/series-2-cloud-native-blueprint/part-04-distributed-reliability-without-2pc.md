---
title: "Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Outbox & DLQs"
published: false
description: "Achieving RPO = 0 and zero double-charges across microservices using Lua idempotency, @Version locking, SKIP LOCKED Outbox, and DLQs."
tags: microservices, systemdesign, database, kafka
series: "Beyond CRUD Microservices: Cloud-Native Blueprint"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

Every distributed payment platform eventually confronts the same architectural trap: **how do you mutate an ACID financial balance in PostgreSQL *and* publish an event to Apache Kafka without ever losing an event or charging a customer twice?**

Reach for **Distributed Two-Phase Commit (2PC / XA)** across your database and message broker, and cross-node coordinator locks will torpedo your tail latency and availability the moment one broker hiccups. Fall back to a **naive dual-write** (`repository.save()` followed by `kafkaTemplate.send()`), and a single pod restart between those two lines silently desynchronizes your ledger from fraud analytics, merchant dashboards, and downstream settlement forever.

In [**Project Ariel**](https://github.com/linhtch90/ariel-system)—our open-source, `23,500+ RPS`, `<15ms P99` cloud-native payment and telemetry platform—we achieve **`RPO = 0` durability and strict zero double-charging without 2PC**. Whether your stack runs on Java, Go, Rust, or TypeScript, the blueprint is universal: compose small, fast, local atomic primitives into a **Defense-in-Depth Reliability Pipeline**.

{% github linhtch90/ariel-system %}

| Consistency Strategy | Write Latency (`P99`) | Failure Mode Under Pod Crash / Network Partition | Throughput Ceiling |
| :--- | :---: | :--- | :--- |
| **Naive Dual-Write** (`DB commit` $\rightarrow$ `Broker send`) | `~8 ms` | **Silent Data Loss**: Money moves in DB, event vanishes forever. | High, but financially unsafe |
| **Distributed 2PC / XA Coordinator** | `45 – 250+ ms` | **Availability Collapse**: Coordinator locks block hot rows across nodes. | Low (`<1,500 RPS` under contention) |
| **Idempotency + `@Version` + `SKIP LOCKED` Outbox** | **`13.6 ms`** | **Self-Healing (`RPO = 0`)**: Local ACID commit + at-least-once verified relay. | **`23,500+ RPS`** per JVM |

---

## 1. Anchor Reliability in Explicit Business Invariants

Before writing a single retry policy or Kafka producer config, define the invariants your system must never violate—even during mobile retry storms, rolling deploys, or broker failovers. In [`02-business-domain-and-scenarios.md`](https://github.com/linhtch90/ariel-system/blob/main/docs/developer-guide/02-business-domain-and-scenarios.md), Project Ariel enforces **four non-negotiable financial invariants**:

1. **Invariant 1 — Zero Double-Charging (Strict Idempotency)**: Multiple requests carrying the same `(tenantId, idempotencyKey)` execute the ledger mutation **at most once** and replay the original receipt with `idempotentReplay = true`.
2. **Invariant 2 — Risk Before Mutation**: No command touches `ariel-ledger-service` unless `ariel-risk-engine` explicitly returns `RiskDecision.Approved`. Both `Rejected` and `ManualReviewRequired` flows leave `account_balances` untouched.
3. **Invariant 3 — Atomic Ledger + Event Emission (Zero Dual-Write)**: Every committed `LedgerEntryEntity` in PostgreSQL has a matching `OutboxEventEntity` committed in the **exact same local ACID transaction** (`Propagation.MANDATORY`).
4. **Invariant 4 — Read Queries Never Degrade Live Checkouts**: Analytical `SUM()` and `quantile(0.99)` queries hit ClickHouse, ScyllaDB, and Redis via `ariel-query-service`—never the live PostgreSQL ledger.

Here is how those invariants map onto four sequential defense barriers across our microservices:

```text
Client POST /api/v1/transactions (X-Tenant-Id + Idempotency-Key)
   │
   ▼  [Barrier 1: Edge Idempotency Lock — L1 Caffeine + L2 Redis Lua]
   ├── Completed(json) ────────► HTTP 200 OK (<1ms replay, idempotentReplay=true)
   ├── ConcurrentInProgress ───► HTTP 409 Conflict (blocks parallel double-tap)
   └── Acquired(lockKey)
          │
          ▼  [Risk Gate: Parallel StructuredTaskScope -> RiskDecision.Approved]
          │
          ▼  [Barrier 2 & 3: Single Local PostgreSQL ACID Transaction]
   ┌────────────────────────────────────────────────────────────────────┐
   │ 1. UPDATE account_balances ... WHERE version = ? (@Version lock)   │
   │ 2. INSERT INTO ledger_entries (...)                                │
   │ 3. INSERT INTO outbox_events (..., published=false) [MANDATORY TX] │
   └──────────────────────────────┬─────────────────────────────────────┘
          │                       │
          ▼                       ▼  [Async OutboxRelayWorker]
   HTTP 202 Accepted        SELECT ... FOR UPDATE SKIP LOCKED (batch=100)
   (Receipt cached 24h)     ──► Kafka (acks=all) ──► sendFuture.get() ──► markPublished
                                       │
                                       ▼  [Barrier 4: Poison-Pill Quarantine]
                            Valid micro-batches ──► ClickHouse + ScyllaDB + Redis
                            Corrupt / Poison rows ─► ariel.dlq & ariel.batch.dlq
```

---

## 2. Barrier 1: Edge Idempotency (`202` vs. `200` vs. `409`)

Imagine Alice taps "Pay $120.50" right as her train enters a subway tunnel. Our servers commit the payment, but the cellular connection drops before her phone receives the HTTP response. Three seconds later, the mobile SDK retries with the identical `Idempotency-Key`.

In [`RedisIdempotencyService.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/RedisIdempotencyService.java), an atomic Redis Lua script checks `ariel:idemp:{tenantId}:{idempotencyKey}` and sets an `__IN_PROGRESS__` marker with a `PX` millisecond lease in a single round-trip—preventing TOCTOU race conditions between concurrent pods:

```lua
local current = redis.call('GET', KEYS[1])
if current then
    return current
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 'ACQUIRED'
```

Inside [`IngestionOrchestrationUseCase.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java) and [`IngestionController.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/web/IngestionController.java), a sealed `IdempotencyStatus` drives deterministic HTTP semantics:

```java
IdempotencyStatus idempStatus = idempotencyService.tryAcquire(
        ctx.tenantId(), ctx.idempotencyKey(), Duration.ofSeconds(60));

return switch (idempStatus) {
    case IdempotencyStatus.Completed(var cachedJson) -> {
        TransactionReceipt cached = jsonMapper.readValue(cachedJson, TransactionReceipt.class);
        yield new TransactionReceipt(
                cached.transactionId(), cached.correlationId(), cached.tenantId(),
                cached.accountId(), cached.amount(), cached.currency(), cached.status(),
                cached.riskScore(), true, // idempotentReplay = true -> HTTP 200 OK!
                Duration.ofNanos(System.nanoTime() - startNanos).toMillis(), cached.processedAt());
    }
    case IdempotencyStatus.ConcurrentInProgress(_) -> throw new ArielBusinessException(
            HttpStatus.CONFLICT, "DUPLICATE_IN_FLIGHT_REQUEST",
            "A request with the same Idempotency-Key is currently in progress: " + ctx.idempotencyKey());
    case IdempotencyStatus.Acquired(var lockKey) ->
            executeProtectedFastPath(command, ctx, lockKey, startNanos); // -> HTTP 202 Accepted
};
```

Notice the crucial `catch (RuntimeException e)` cleanup inside `executeProtectedFastPath`: if the Risk Engine rejects the transaction (`HTTP 422`) or a downstream circuit breaker trips (`HTTP 503`), we invoke `idempotencyService.releaseOnFailure(lockKey)` to purge `__IN_PROGRESS__` across the cluster—ensuring transient faults never permanently brick a client's retry key.

---

## 3. Barrier 2: `@Version` Optimistic Locking on Hot Balances

Idempotency stops duplicate *identical* requests, but what happens when two *legitimate, distinct* payouts hit the same corporate merchant account on the exact same millisecond?

Acquiring pessimistic `SELECT ... FOR UPDATE` row locks on hot accounts serializes database connections under load. Instead, [`AccountBalanceEntity.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/domain/AccountBalanceEntity.java) pairs immutable append-only `ledger_entries` with JPA `@Version` optimistic concurrency control on `account_balances`:

```sql
-- services/ariel-ledger-service/src/main/resources/db/migration/V1__init_ledger_and_outbox.sql
CREATE TABLE IF NOT EXISTS account_balances (
    account_id VARCHAR(64) PRIMARY KEY,
    tenant_id  VARCHAR(64) NOT NULL,
    balance    DECIMAL(19, 4) NOT NULL,
    currency   VARCHAR(12) NOT NULL,
    version    BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);
```

Hibernate compiles every balance update into `UPDATE account_balances SET balance = ?, version = version + 1 WHERE account_id = ? AND version = ?`. If two virtual threads race on `version = 0`, one commits cleanly while the loser immediately throws `ObjectOptimisticLockingFailureException`—guaranteeing **zero lost updates** without holding long pessimistic locks across network hops.

---

## 4. Barrier 3: `Propagation.MANDATORY` & `SKIP LOCKED` Outbox (`acks=all`)

Inside [`LedgerCommandService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/service/LedgerCommandService.java), updating the balance, inserting the immutable `LedgerEntryEntity`, and staging the `ValidatedTransactionEvent` happen inside one `@Transactional` boundary. To make accidental dual-writes impossible at compile/runtime, [`TransactionalOutboxPublisher.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java) enforces **`Propagation.MANDATORY`**:

```java
@Transactional(propagation = Propagation.MANDATORY)
public OutboxEventEntity stageEvent(String aggregateType, String aggregateId, String topic, Object payload) {
    var ctx = RequestContextHolder.current();
    String json = jsonMapper.writeValueAsString(payload);
    return outboxRepository.save(new OutboxEventEntity(
            UUID.randomUUID().toString(), aggregateType, aggregateId,
            topic, json, ctx.correlationId(), ctx.tenantId(), Instant.now()
    ));
}
```

If any developer ever calls `stageEvent(...)` outside an active database transaction, Spring immediately throws `IllegalTransactionStateException`.

Next, how do 10 horizontally scaled ledger pods drain `outbox_events` concurrently without publishing every event 10 times? [`OutboxEventRepository.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxEventRepository.java) combines `PESSIMISTIC_WRITE` with Jakarta Persistence lock timeout `-2` (`FOR UPDATE SKIP LOCKED` in PostgreSQL), while [`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java) blocks on broker ISR acknowledgment (`acks=all`):

```java
// OutboxEventRepository.java — non-blocking disjoint batch claiming across pods
@Lock(LockModeType.PESSIMISTIC_WRITE)
@QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
@Query("SELECT o FROM OutboxEventEntity o WHERE o.published = false ORDER BY o.createdAt ASC")
List<OutboxEventEntity> lockNextUnpublishedBatch(Pageable pageable);
```

```java
// OutboxRelayWorker.java — verified ISR delivery before marking published=true
var sendFuture = kafkaTemplate.send(record);
if (sendFuture != null) {
    sendFuture.get(brokerAckTimeoutMs, TimeUnit.MILLISECONDS);
}
event.markPublished(now);
```

> **Production War Story: Two Subtle Bugs That Silently Break Homemade Outboxes**
> Early outbox implementations almost always harbor two production time bombs. First, polling with plain `SELECT ... WHERE published = false LIMIT 100` works fine in single-pod staging, then spews **N-way duplicate Kafka events** the moment Kubernetes scales your service to `N` pods; `FOR UPDATE SKIP LOCKED` lets Pod B instantaneously skip rows locked by Pod A and grab rows `101..200` with zero lock-wait stalls. Second, calling `kafkaTemplate.send(record)` *without* `.get(timeoutMs, MILLISECONDS)` only enqueues the record into the JVM's in-memory `RecordAccumulator` buffer—if the pod is `OOMKilled` during a Kafka leader election after committing `published = true`, your `RPO = 0` guarantee evaporates. Always configure `acks: all` and await the broker future before marking the row published!

---

## 5. Barrier 4: Poison-Pill Dead-Letter Queues (`ariel.dlq` & `ariel.batch.dlq`)

At-least-once delivery means consumers *will* eventually encounter a schema-corrupted payload or sanctioned-account violation. Without isolation, a single poison pill triggers an infinite consumer retry loop—halting millions of valid events behind it.

![Project Ariel Resilience & Scaling Topology](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png)

Project Ariel quarantines poison pills in both streaming and batch planes without dropping surrounding valid traffic:

- **Streaming Plane (`ariel.dlq`)**: [`ValidatedTransactionStreamProcessor.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java) validates each raw payload up front; malformed JSON is routed directly to `ariel.dlq`, while valid events proceed through `Gatherers.windowFixed(100)` micro-batches into ScyllaDB, ClickHouse, and Redis in parallel.
- **Chunked Batch Plane (`ariel.batch.dlq` + `PROPAGATION_REQUIRES_NEW`)**: When Spring Batch 6 skips a corrupt record inside a 1,000-item chunk, it **rolls back the active chunk transaction** before replaying the good items. If your `SkipListener` inserts into `batch_dead_letters` on that same transaction, PostgreSQL rolls back your forensic audit record too! In [`BatchDeadLetterSkipListener.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java), we isolate dead-letter persistence inside an independent **`PROPAGATION_REQUIRES_NEW`** transaction:

```java
public BatchDeadLetterSkipListener(
        JdbcTemplate jdbcTemplate,
        PlatformTransactionManager transactionManager,
        JsonMapper jsonMapper,
        ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider) {
    this.jdbcTemplate = jdbcTemplate;
    this.requiresNewTx = new TransactionTemplate(transactionManager);
    this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    this.jsonMapper = jsonMapper;
    this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
}

// Survives outer Spring Batch chunk rollbacks + alerts ops on ariel.batch.dlq
requiresNewTx.executeWithoutResult(_ -> jdbcTemplate.update(
        INSERT_DLQ_SQL,
        UUID.randomUUID().toString(), jobName, batchId, itemId,
        payload, truncatedReason, Timestamp.from(Instant.now())
));
if (kafkaTemplate != null) {
    kafkaTemplate.send("ariel.batch.dlq", itemId, payload);
}
```

---

## 6. Run It Locally

Verify `@Version` optimistic locking, `Propagation.MANDATORY` enforcement, `SKIP LOCKED` outbox relaying, and 5,000-event poison-pill stream isolation right now with zero Docker containers required:

```bash
git clone https://github.com/linhtch90/ariel-system.git
cd ariel-system

# 1. Verify atomic Balance + Ledger + Outbox commit, @Version locking & MANDATORY propagation
./gradlew :services:ariel-ledger-service:test :libs:ariel-outbox-starter:test --info

# 2. Inject 25 poison pills into a 5,000-event Kafka flood and verify 100% DLQ isolation
./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "io.ariel.chaos.ChaosFaultInjectionResilienceTest.chaos4_*" --info
```

---

## Series Navigation & Companion Reading

- **Series Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **Previous in Series 2**: [Part 3 — Practical CQRS & Polyglot Persistence: Separating OLTP Ledgers, OLAP Analytics, Streaming & Cutoff Batch](./part-03-practical-cqrs-and-polyglot-persistence.md)
- **Next in Series 2**: [Part 5 — How Elite Teams Test Microservices: Running 7 Services, Load & Chaos Suites Locally with Zero Docker](./part-05-five-layer-zero-docker-testing-pyramid.md)
- **Companion Deep-Dives**:
  - [Series 1, Part 3 — The Durable Financial Spine: Connecting PostgreSQL 17, Flyway, Spring Batch 6 & ZooKeeper-less Kafka KRaft](../series-1-anatomy-of-the-stack/part-03-durable-spine-postgres-batch-and-kafka.md)
  - [Series 3, Part 2 — Never Double-Charge a Customer: Atomic Redis Lua Idempotency, Sealed Types & Two-Tier Near-Caching](../series-3-java25-and-springboot4/part-02-atomic-lua-idempotency-and-near-cache.md)
  - [Series 3, Part 3 — Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()` to ClickHouse & ScyllaDB](../series-3-java25-and-springboot4/part-03-zero-dual-writes-outbox-and-stream-gatherers.md)
