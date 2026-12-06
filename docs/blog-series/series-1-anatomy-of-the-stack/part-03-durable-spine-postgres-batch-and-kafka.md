---
title: "The Durable Financial Spine: Wiring PostgreSQL 17, Flyway, Spring Batch 6 & Kafka KRaft"
published: false
description: "Zero dual-writes (RPO=0) with PostgreSQL 17 @Version locking, FOR UPDATE SKIP LOCKED Outbox, Kafka 3.9 KRaft acks=all, and Spring Batch 6."
tags: architecture, postgres, kafka, database
series: "Anatomy of a Modern Fintech Stack"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

The classic way junior fintech architectures lose money isn't a database crash—it's the **dual-write gap**: committing a ledger row to PostgreSQL on line 72, calling `kafkaTemplate.send(...)` on line 73, and watching the pod get OOM-killed in the 400 microseconds between them. Now the customer's balance changed, but fraud analytics, settlement reports, and downstream webhooks never heard about it.

In **Project Ariel**, our durability contract is non-negotiable (`RPO = 0`, zero dual-writes, zero lost batch items). We achieve this without painful distributed 2-Phase Commit (XA) by wiring **PostgreSQL 17**, **Flyway**, **Apache Kafka 3.9 (ZooKeeper-less KRaft)**, and **Spring Batch 6.0.6** around shared ACID tables and row-level lock queues.

{% github linhtch90/ariel-system %}

Welcome to **Part 3** of *Anatomy of a Modern Fintech Stack*, where we trace every byte from the ACID ledger write through multi-pod Outbox relays and `22,300+ records/sec` partitioned batch engines.

### At-a-Glance: The Durable Spine Connection Matrix

| Component | Source File | Backing Table / Topic | Durability & Concurrency Contract |
| :--- | :--- | :--- | :--- |
| **ACID Ledger** | [`LedgerCommandService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/service/LedgerCommandService.java) | `account_balances`, `ledger_entries` | `@Version` optimistic locking + `DECIMAL(19,4)` |
| **Outbox Publisher** | [`TransactionalOutboxPublisher.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java) | `outbox_events` | `Propagation.MANDATORY` inside caller's ACID tx |
| **Outbox Relay** | [`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java) | `ariel.transactions.validated` (`12` parts) | `FOR UPDATE SKIP LOCKED` + `acks=all` ISR wait |
| **Keyset Batch** | [`KeysetStagingItemReader.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) | `batch_staging_items` -> `ledger_entries` | $O(1)$ `item_seq > ?` seek across 8 VT partitions |
| **Batch DLQ** | [`BatchDeadLetterSkipListener.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java) | `batch_dead_letters` + `ariel.batch.dlq` | `PROPAGATION_REQUIRES_NEW` survives chunk rollback |

![Project Ariel Data Flow Sequence](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png)

---

## Why These Tools (And Not the Alternatives)

1. **PostgreSQL 17 + `FOR UPDATE SKIP LOCKED` Outbox over Debezium CDC or 2PC**: Debezium Kafka Connect requires operating an extra stateful cluster and parsing WAL replication slots. Polling `outbox_events` with `PESSIMISTIC_WRITE` + `SKIP LOCKED` (`timeout = -2`) turns PostgreSQL 17 itself into a zero-contention multi-pod work queue with zero external infrastructure.
2. **Apache Kafka 3.9 in KRaft Mode over ZooKeeper Kafka or RabbitMQ**: In [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml), `apache/kafka:3.9.0` runs `KAFKA_PROCESS_ROLES: broker,controller` on a single binary (`:9092` client, `:9093` Raft quorum) with `12` default partitions—eliminating ZooKeeper operational toil while retaining replayable log storage that AMQP queues discard on consumption.
3. **Spring Batch 6.0.6 on Virtual Threads + Keyset Seek over Spark or `OFFSET` Paging**: Spinning up JVM Spark clusters for nightly cutoff reconciliation adds minutes of scheduling overhead. Spring Batch 6 running 8 Virtual Thread partitions with `WHERE item_seq > ?` index seeks hits **22,300+ records/sec** inside a lightweight `1Gi` pod without `OFFSET` scan degradation.

---

## Deep Wiring 1: Atomic `@Version` Ledger + `SKIP LOCKED` Outbox to Kafka KRaft

Here is the exact write-plane sequence across `ariel-ledger-service` (`:8083`) and `libs/ariel-outbox-starter`:

```text
POST /api/v1/ledger/entries
   │
   ▼  BEGIN PostgreSQL 17 Transaction (@Transactional)
   ├── 1. UPDATE account_balances SET balance = ?, version = version + 1 WHERE account_id = ? AND version = ?
   ├── 2. INSERT INTO ledger_entries (...)            [Immutable audit row]
   └── 3. INSERT INTO outbox_events (published=false) [Propagation.MANDATORY via Jackson 3 JsonMapper]
      COMMIT ──► Fast Path returns HTTP 202 Receipt in ~13.6ms P99!
   │
   ▼  Async OutboxRelayWorker (@Scheduled 500ms across N horizontally scaled pods)
   ├── SELECT ... FROM outbox_events WHERE published=false ORDER BY created_at ASC FOR UPDATE SKIP LOCKED
   ├── kafkaTemplate.send(ProducerRecord with X-Correlation-Id & X-Tenant-Id).get(5000ms) [acks=all]
   └── event.markPublished(now) ──► COMMIT
```

Inside [`LedgerCommandService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/service/LedgerCommandService.java), updating the `@Version`-guarded `AccountBalanceEntity`, recording the immutable `LedgerEntryEntity`, and staging the `ValidatedTransactionEvent` happen inside one atomic database transaction:

```java
@Transactional
public LedgerEntryDto commitTransaction(LedgerEntryDto command) {
    Instant now = Instant.now();
    String txId = (command.transactionId() == null || command.transactionId().isBlank())
            ? UUID.randomUUID().toString()
            : command.transactionId();

    // 1. Update Account Balance with @Version optimistic locking
    AccountBalanceEntity account = accountBalanceRepository.findById(command.accountId())
            .orElseGet(() -> new AccountBalanceEntity(
                    command.accountId(), command.tenantId(), BigDecimal.ZERO, command.currency(), now
            ));
    BigDecimal newBalance = account.applyMovement(command.amount(), now);
    accountBalanceRepository.save(account);

    // 2. Persist immutable Ledger Entry
    LedgerEntryEntity entry = new LedgerEntryEntity(
            txId, command.correlationId(), command.tenantId(), command.accountId(),
            command.counterpartyId(), command.amount(), command.currency(),
            command.region(), command.riskScore(), newBalance, now
    );
    ledgerEntryRepository.save(entry);

    // 3. Stage Transactional Outbox event in the exact same ACID transaction
    ValidatedTransactionEvent eventPayload = new ValidatedTransactionEvent(
            UUID.randomUUID().toString(), txId, command.correlationId(), command.tenantId(),
            command.accountId(), command.counterpartyId(), command.amount(),
            command.currency(), command.region(), command.riskScore(), newBalance, now
    );
    outboxPublisher.stageEvent("LedgerTransaction", txId, VALIDATED_TRANSACTIONS_TOPIC, eventPayload);
    // ...
```

Notice two critical safeguards in `libs/ariel-outbox-starter`:
- [`TransactionalOutboxPublisher.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java) annotates `stageEvent(...)` with `@Transactional(propagation = Propagation.MANDATORY)`. Calling it outside an active DB transaction throws immediately at compile/test time—making dual-writes structurally impossible.
- [`OutboxEventRepository.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxEventRepository.java) and [`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java) claim disjoint 100-row micro-batches via `jakarta.persistence.lock.timeout = "-2"` (`SKIP LOCKED`), attach `X-Correlation-Id` and `X-Tenant-Id` Kafka headers, and **block the virtual thread on `sendFuture.get(brokerAckTimeoutMs, MILLISECONDS)`** (`spring.kafka.producer.acks=all`) before flipping `published = true`:

```java
@Lock(LockModeType.PESSIMISTIC_WRITE)
@QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2"))
@Query("SELECT o FROM OutboxEventEntity o WHERE o.published = false ORDER BY o.createdAt ASC")
List<OutboxEventEntity> lockNextUnpublishedBatch(Pageable pageable);
```

Inside [`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java), each locked event is dispatched with correlation and tenant headers and only marked published *after* Kafka's KRaft quorum acknowledges ISR replication:

```java
ProducerRecord<String, String> record = new ProducerRecord<>(
        event.getTopic(),
        event.getAggregateId(),
        event.getPayloadJson()
);
record.headers().add(
        RequestContextHolder.HEADER_CORRELATION_ID,
        event.getCorrelationId().getBytes(StandardCharsets.UTF_8)
);
record.headers().add(
        RequestContextHolder.HEADER_TENANT_ID,
        event.getTenantId().getBytes(StandardCharsets.UTF_8)
);
var sendFuture = kafkaTemplate.send(record);
if (sendFuture != null) {
    sendFuture.get(brokerAckTimeoutMs, TimeUnit.MILLISECONDS);
}
event.markPublished(now);
```

---

## Deep Wiring 2: ZooKeeper-Less Kafka 3.9 KRaft & Flyway Financial Schemas

In [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml), Kafka 3.9 boots in combined `broker,controller` KRaft mode with `12` default partitions and zero rebalance delay—giving local dev and CI the exact partition concurrency topology used in production:

```yaml
  kafka:
    image: apache/kafka:3.9.0
    container_name: ariel-kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_NUM_PARTITIONS: 12
```

Meanwhile, [`V1__init_ledger_and_outbox.sql`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/resources/db/migration/V1__init_ledger_and_outbox.sql) pairs `DECIMAL(19, 4)` monetary columns and optimistic `version` counters with a targeted partial-order index `idx_outbox_unpublished (published, created_at)` so `OutboxRelayWorker` scans stay sub-millisecond even as historical volume grows.

---

## Deep Wiring 3: Partitioned Spring Batch 6 (`O(1)` Keyset Seek + `REQUIRES_NEW` DLQ)

While the streaming fast path handles real-time API traffic, institutional partners drop multi-million-row clearing files, and finance requires nightly cutoff settlement reports (`dailySettlementReconciliationJob`) plus outbox pruning (`outboxHousekeepingJob`).

In [`ArielBatchJobsConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java) (`ariel-batch-processor` on `:8086`), `bulkTransactionIngestionJob` fans out 8 parallel worker partitions onto a Virtual Thread executor (`SimpleAsyncTaskExecutor` with `setVirtualThreads(true)`). Instead of `JdbcPagingItemReader` with `OFFSET`—which slows down quadratically at row 2,000,000—[`KeysetStagingItemReader.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) uses composite index `idx_staging_keyset_seek (batch_id, partition_bucket, item_seq)` and checkpoints `lastSeenSeq` into Spring Batch's `ExecutionContext`:

```java
private static final String KEYSET_SEEK_SQL = """
        SELECT item_seq, batch_id, partition_bucket, item_id, tenant_id, account_id,
               counterparty_id, amount, currency, region, risk_score, occurred_at
        FROM batch_staging_items
        WHERE batch_id = ?
          AND partition_bucket = ?
          AND item_seq > ?
        ORDER BY item_seq ASC
        FETCH FIRST ? ROWS ONLY
        """;
```

When a corrupt row triggers a skip inside a 1,000-item chunk, Spring Batch rolls back the chunk transaction before re-attempting valid items. If [`BatchDeadLetterSkipListener.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java) wrote to `batch_dead_letters` on that same transaction, the quarantine audit record would vanish with the rollback! Wrapping the insert in `PROPAGATION_REQUIRES_NEW` guarantees every poison pill is permanently recorded and published to `ariel.batch.dlq`:

```java
this.requiresNewTx = new TransactionTemplate(transactionManager);
this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
// ...
requiresNewTx.executeWithoutResult(_ -> jdbcTemplate.update(
        INSERT_DLQ_SQL,
        UUID.randomUUID().toString(), jobName, batchId, itemId,
        payload, truncatedReason, Timestamp.from(Instant.now())
));
```

> **Production War Story: Flyway Classpath Collisions & Spring Batch 6 Package Shifts**
> Two migrations pitfalls hit us when connecting `ariel-ledger-service` and `ariel-batch-processor` to the same `ariel_ledger` PostgreSQL database (and combined system test classpath):
> 1. **Namespacing Flyway Migrations**: If two services define `classpath:db/migration/V1__*.sql` against one database or shared test runner, Flyway throws a checksum/version collision! In [`services/ariel-batch-processor/src/main/resources/application.yml`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/resources/application.yml), isolating batch DDL under `locations: classpath:db/batch-migration` and `table: flyway_batch_schema_history` eliminated every conflict cleanly.
> 2. **Spring Batch 6.0.6 Modularization**: In Spring Boot 4.1.2, Batch 6 moved `ItemReader`, `ItemWriter`, and `ExecutionContext` into `org.springframework.batch.infrastructure.*`, requires `spring-boot-starter-batch-jdbc`, and mandates calling `.faultTolerant()` explicitly on `StepBuilder` before `.skip(...)` / `.retry(...)`.

---

## Verify & Run It Yourself

Verify the Outbox `SKIP LOCKED` relay, optimistic locking, and `22,300+ rec/sec` batch benchmark locally, or spin up PostgreSQL 17 + Kafka 3.9 KRaft:

```bash
# 1. Run Outbox, Ledger ACID, and Partitioned Spring Batch 6 integration + throughput benchmarks
./gradlew :libs:ariel-outbox-starter:test :services:ariel-ledger-service:test \
  :services:ariel-batch-processor:test \
  :tests:ariel-load-and-chaos-tests:test --tests "*HighVolumeBatchProcessingBenchmarkTest*"

# 2. Optional: Boot PostgreSQL 17 + ZooKeeper-less Kafka 3.9 KRaft and trigger EOD Settlement
docker compose up -d postgres kafka
curl -s -X POST http://localhost:8086/api/v1/batch/jobs/launch \
  -H "Content-Type: application/json" \
  -d '{"jobName":"dailySettlementReconciliationJob","partitionCount":8,"chunkSize":1000}'
```

---

## Series Navigation & Companion Reading

- **Previous in Series 1**: [<- Part 2 — The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey (L2, Lua & Pub/Sub) Work as One](./part-02-sub-millisecond-edge-and-memory-layer.md)
- **Next in Series 1**: [Part 4 — ClickHouse and ScyllaDB Together: Pairing Columnar OLAP with Wide-Column Telemetry Behind Kafka ->](./part-04-analytical-power-duo-clickhouse-and-scylladb.md)
- **Series 2 Companion (System Design)**: [Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Transactional Outbox & DLQs](../series-2-cloud-native-blueprint/part-04-distributed-reliability-without-2pc.md)
- **Series 3 Companions (Java 25 Deep-Dives)**: [Zero Dual-Writes (`RPO = 0`): `SKIP LOCKED` Outbox + Java 25 `Stream.gather()`](../series-3-java25-and-springboot4/part-03-zero-dual-writes-outbox-and-stream-gatherers.md) • [22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 on Virtual Threads](../series-3-java25-and-springboot4/part-04-spring-batch-6-virtual-threads-keyset-seek.md)
