---
title: "Zero Dual-Writes (RPO = 0): SKIP LOCKED Outbox + Java 25 Stream.gather() to ClickHouse & ScyllaDB"
published: false
description: "Eliminate PostgreSQL-to-Kafka dual-writes with SKIP LOCKED outbox relays and fan out micro-batches via Java 25 Stream.gather()."
tags: java, springboot, kafka, database
series: "23k RPS Fintech Engine on Java 25 & Spring Boot 4"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

Here is the silent killer lurking inside thousands of event-driven microservices:

```java
// ❌ THE DUAL-WRITE BUG — DO NOT SHIP THIS IN FINTECH
ledgerRepository.save(entry);
kafkaTemplate.send("ariel.transactions.validated", event);
```

If the pod is `OOMKilled`, loses network connectivity, or rolls during a Kubernetes deployment **between line 1 and line 2**, PostgreSQL permanently commits the customer's debit while Apache Kafka never hears about it. Conversely, if you publish to Kafka *before* PostgreSQL commits and the database rolls back on an optimistic lock conflict, downstream analytics and settlement pipelines ingest a phantom payment.

In [**Project Ariel**](https://github.com/linhtch90/ariel-system), we achieve **zero dual-writes (`RPO = 0`)** without slow XA Two-Phase Commits, and stream **5,000+ validated financial events per burst** into ClickHouse and ScyllaDB with zero poison-pill stalls:

- **ACID Ledger + Outbox Commit**: `@Transactional` + `Propagation.MANDATORY` in PostgreSQL 17
- **Contention-Free Multi-Pod Relay**: `PESSIMISTIC_WRITE` + `FOR UPDATE SKIP LOCKED` + `acks=all` ISR verification
- **In-Stream Micro-Windowing**: **Java 25 `Stream.gather(Gatherers.windowFixed(100))`** (JEP 485)
- **Parallel Polyglot Sinks**: `StructuredTaskScope` fan-out to ClickHouse `JSONEachRow` & ScyllaDB `UNLOGGED BATCH`, backed by `ariel.dlq`

{% github linhtch90/ariel-system %}

Let's dissect every link of this pipeline from the PostgreSQL commit down to the columnar and wide-column storage engines.

---

## 1. Enforcing Atomic Outbox Staging with `Propagation.MANDATORY`

When [`LedgerCommandService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/service/LedgerCommandService.java) commits an approved payment, it updates `account_balances` (guarded by `@Version` optimistic locking), inserts an immutable `ledger_entries` row, and stages an `outbox_events` row inside **one atomic PostgreSQL transaction** ([`V1__init_ledger_and_outbox.sql`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/resources/db/migration/V1__init_ledger_and_outbox.sql)).

To make it architecturally impossible for a developer to stage an outbox event *outside* an active database transaction, [`TransactionalOutboxPublisher.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java) enforces **`Propagation.MANDATORY`**:

```java
public class TransactionalOutboxPublisher {

    private final OutboxEventRepository outboxRepository;
    private final JsonMapper jsonMapper;

    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxEventEntity stageEvent(String aggregateType, String aggregateId, String topic, Object payload) {
        var ctx = RequestContextHolder.current();
        String json = jsonMapper.writeValueAsString(payload);
        OutboxEventEntity entity = new OutboxEventEntity(
                UUID.randomUUID().toString(),
                aggregateType,
                aggregateId,
                topic,
                json,
                ctx.correlationId(),
                ctx.tenantId(),
                Instant.now()
        );
        return outboxRepository.save(entity);
    }
}
```

If anyone invokes `stageEvent(...)` without an enclosing `@Transactional` boundary, Spring throws `IllegalTransactionStateException` immediately in unit/integration tests—catching accidental dual-writes before code ever reaches CI. Notice also how `RequestContextHolder.current()` pulls `correlationId` and `tenantId` straight from our Java 25 `ScopedValue` so async consumers preserve end-to-end distributed trace context.

---

## 2. Multi-Pod Relay: `FOR UPDATE SKIP LOCKED` + Verified Broker ISR Acks

Staging rows into `outbox_events` (indexed by `idx_outbox_unpublished ON outbox_events (published, created_at)`) is only half the battle. When `ariel-ledger-service` scales out to 20 pods under Kubernetes HPA, a naive `SELECT ... WHERE published = false LIMIT 100` causes all 20 pods to read the **exact same 100 rows** and blast 20x duplicate events into Kafka!

In [`OutboxEventRepository.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxEventRepository.java), we combine JPA `@Lock(LockModeType.PESSIMISTIC_WRITE)` with Jakarta Persistence's magic `timeout = "-2"` hint (`LockOptions.SKIP_LOCKED` in Hibernate / PostgreSQL `FOR UPDATE SKIP LOCKED`):

```java
public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
    @Query("SELECT o FROM OutboxEventEntity o WHERE o.published = false ORDER BY o.createdAt ASC")
    List<OutboxEventEntity> lockNextUnpublishedBatch(Pageable pageable);
}
```

Now, Pod 1 locks rows `1..100`, and 2 milliseconds later Pod 2 executes the exact same query—instantly skipping rows `1..100` without blocking and claiming rows `101..200`.

Inside [`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java), we never fire-and-forget `kafkaTemplate.send(...)`. On a Virtual Thread, blocking on `sendFuture.get(...)` costs almost zero OS resources while guaranteeing the Kafka leader and all In-Sync Replicas (`acks=all`) have persisted the record before `event.markPublished(now)` commits:

```java
@Scheduled(
        initialDelayString = "${ariel.outbox.initial-delay-ms:2000}",
        fixedDelayString = "${ariel.outbox.poll-interval-ms:500}"
)
@Transactional
public int relayPendingBatch() {
    List<OutboxEventEntity> batch = outboxRepository.lockNextUnpublishedBatch(PageRequest.of(0, 100));
    if (batch.isEmpty()) {
        return 0;
    }

    int relayed = 0;
    Instant now = Instant.now();
    for (OutboxEventEntity event : batch) {
        try {
            if (kafkaTemplate != null) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        event.getTopic(), event.getAggregateId(), event.getPayloadJson()
                );
                record.headers().add(RequestContextHolder.HEADER_CORRELATION_ID,
                        event.getCorrelationId().getBytes(StandardCharsets.UTF_8));
                record.headers().add(RequestContextHolder.HEADER_TENANT_ID,
                        event.getTenantId().getBytes(StandardCharsets.UTF_8));
                var sendFuture = kafkaTemplate.send(record);
                if (sendFuture != null) {
                    sendFuture.get(brokerAckTimeoutMs, TimeUnit.MILLISECONDS);
                }
            }
            event.markPublished(now);
            relayed++;
        } catch (Exception e) {
            log.warn("Transient failure relaying outbox eventId={}: {}", event.getEventId(), e.getMessage());
        }
    }
    return relayed;
}
```

> **Production War Story: Fire-and-Forget `kafkaTemplate.send()` Lies About Durability**
> A shockingly common outbox bug is calling `kafkaTemplate.send(record)` without awaiting its `CompletableFuture`, immediately flipping `published = true`, and committing the DB transaction. When Kafka's internal producer buffer fills or a broker leader election fails 200ms later, the async callback logs an error—but PostgreSQL has already marked the outbox row `published = true`, silently dropping financial events! Awaiting `sendFuture.get(brokerAckTimeoutMs, MILLISECONDS)` on Virtual Threads keeps `published = false` on any broker failure so the next poll retries cleanly.

![Project Ariel System Architecture](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png)

---

## 3. Java 25 `Stream.gather(Gatherers.windowFixed(100))` + Poison-Pill DLQ

Downstream in `ariel-stream-processor`, inserting events one-by-one into ClickHouse or ScyllaDB destroys throughput (creating thousands of tiny `MergeTree` parts in ClickHouse). Yet a single malformed JSON message in a 5,000-record Kafka batch must never block the remaining 4,999 valid payments.

In [`ValidatedTransactionStreamProcessor.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java), we first quarantine poison pills to **`ariel.dlq`**, then use **Java 25's finalized Stream Gatherers API (JEP 485)** to slice the valid stream into 100-event micro-windows and fan each window out in parallel via `StructuredTaskScope`:

```java
public int processRawBatch(List<String> rawJsonPayloads) {
    List<ValidatedTransactionEvent> validEvents = new ArrayList<>(rawJsonPayloads.size());

    for (String rawJson : rawJsonPayloads) {
        try {
            ValidatedTransactionEvent event = jsonMapper.readValue(rawJson, ValidatedTransactionEvent.class);
            if (event.transactionId() == null || event.tenantId() == null) {
                throw new IllegalArgumentException("Missing required transactionId or tenantId");
            }
            validEvents.add(event);
        } catch (Exception e) {
            routeToDeadLetterQueue(rawJson, e); // Quarantines bad payload to "ariel.dlq"
        }
    }
    if (validEvents.isEmpty()) {
        return 0;
    }

    // Java 25 JEP 485 Stream Gatherers: declarative fixed-size micro-batching!
    List<List<ValidatedTransactionEvent>> microBatches = validEvents.stream()
            .gather(Gatherers.windowFixed(microBatchWindowSize))
            .toList();

    int processedCount = 0;
    for (List<ValidatedTransactionEvent> microBatch : microBatches) {
        fanOutMicroBatchInParallel(microBatch);
        processedCount += microBatch.size();
    }
    return processedCount;
}
```

And `fanOutMicroBatchInParallel` writes simultaneously to all three read-plane projections within a 5-second deadline:

```java
private void fanOutMicroBatchInParallel(List<ValidatedTransactionEvent> microBatch) {
    try (var scope = StructuredTaskScope.open(
            StructuredTaskScope.Joiner.<Integer>awaitAllSuccessfulOrThrow(),
            cf -> cf.withName("polyglot-sink-fanout").withTimeout(Duration.ofSeconds(5)))) {

        scope.fork(() -> polyglotSink.writeScyllaTimeSeriesBatch(microBatch));
        scope.fork(() -> polyglotSink.writeClickHouseOlapBatch(microBatch));
        scope.fork(() -> polyglotSink.updateRedisAndInvalidateProjections(microBatch));

        scope.join();
    } catch (Exception e) {
        throw new IllegalStateException("Failed parallel polyglot sink write: " + e.getMessage(), e);
    }
}
```

---

## 4. Tailored Bulk Protocols: ClickHouse `JSONEachRow` & ScyllaDB `UNLOGGED BATCH`

Each sink adapter speaks its database's fastest native bulk wire protocol:
- **ClickHouse OLAP ([`ClickHouseHttpSinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java))**: Streams newline-delimited JSON (`INSERT INTO ariel_analytics.transaction_events FORMAT JSONEachRow`) over HTTP into a monthly-partitioned `MergeTree` ordered by `(tenant_id, occurred_at, transaction_id)`.
- **ScyllaDB Telemetry ([`ScyllaCqlTelemetrySinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java))**: Groups events by composite partition key `(tenant_id, bucket_day)` first, then executes **single-partition `BatchType.UNLOGGED` CQL batches**—avoiding multi-node coordinator batch-log penalties while maximizing shard-per-core throughput.
- **Near-Cache Invalidation ([`PolyglotAnalyticsSink.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/PolyglotAnalyticsSink.java))**: Calls `nearCache.invalidateClusterWide("ariel:analytics:summary:" + tenantId)` for distinct tenants in the micro-batch so CQRS query pods evict stale summaries immediately.

---

## 5. Reproduce the Outbox & 5,000-Event Stream Chaos Tests Locally

Verify `Propagation.MANDATORY`, `SKIP LOCKED` relay semantics, `Gatherers.windowFixed(100)`, and our **5,000-event + 25-poison-pill Chaos Experiment #4** in seconds:

```bash
# 1. Verify Outbox Starter, Ledger ACID + Optimistic Locking, and Stream Gatherer sinks:
./gradlew :libs:ariel-outbox-starter:test \
          :services:ariel-ledger-service:test \
          :services:ariel-stream-processor:test --info

# 2. Run Chaos Experiment #4 (5,000 valid events + 25 poison pills -> 100% accuracy + ariel.dlq):
./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "io.ariel.chaos.ChaosFaultInjectionResilienceTest" --info
```

---

## Series Navigation & Companion Reading

- **Series Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **Previous in Series 3**: [Part 1 — Farewell Reactive Boilerplate (23.5k RPS Java 25)](part-01-farewell-reactive-23k-rps-java25.md) • [Part 2 — Atomic Redis Lua Idempotency & Two-Tier Near-Caching](part-02-atomic-lua-idempotency-and-near-cache.md)
- **Next in Series 3**: [Part 4 — 22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 on Virtual Threads + $O(1)$ Keyset Seek](part-04-spring-batch-6-virtual-threads-keyset-seek.md)
- **Upcoming in Series 3**: [Part 5 — Chaos Engineering & Resilience4j](part-05-chaos-engineering-flash-sales-and-resilience4j.md) • [Part 6 — Agentic Engineering in Production](part-06-agentic-engineering-in-production.md)
- **Companion Deep-Dives**:
  - [Series 1, Part 3 — The Durable Financial Spine: Connecting PostgreSQL 17, Flyway, Spring Batch 6 & Kafka KRaft](../series-1-anatomy-of-the-stack/part-03-durable-spine-postgres-batch-and-kafka.md)
  - [Series 1, Part 4 — ClickHouse *and* ScyllaDB Together: Columnar OLAP with Wide-Column Telemetry Behind Kafka](../series-1-anatomy-of-the-stack/part-04-analytical-power-duo-clickhouse-and-scylladb.md)
  - [Series 2, Part 4 — Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Transactional Outbox & DLQs](../series-2-cloud-native-blueprint/part-04-distributed-reliability-without-2pc.md)
