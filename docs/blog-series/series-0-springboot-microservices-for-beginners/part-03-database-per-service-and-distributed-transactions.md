---
title: "Database-Per-Service & Distributed Transactions: JPA, Flyway & The Outbox Pattern Explained"
published: false
description: "Why microservices never share tables, how to wire JPA and Flyway, and how to guarantee distributed transactions without slow 2-Phase Commit."
tags: beginners, springboot, database, microservices
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

In [Part 2](./part-02-your-first-springboot-microservice.md), we built a stateless Spring Boot microservice. Now it is time to save real money to a database inside **`ariel-ledger-service` (`:8083`)**.

This is the exact moment every microservice beginner hits a wall:

> *"Wait a second! In my old monolith, I put `@Transactional` on a Java method, and if anything failed, PostgreSQL rolled back the entire checkout automatically. Now `Ingestion`, `Risk`, `Ledger`, and `Analytics` are **separate microservices with separate databases**. How do we keep data consistent across services without corrupting balances?!"*

In **Part 3**, we will tackle **Database-per-Service** (using Spring Data JPA + Flyway) *and* open the curtain on how [**Project Ariel**](https://github.com/linhtch90/ariel-system) guarantees **distributed transaction safety** without grinding to a halt.

{% github linhtch90/ariel-system %}

---

## 1. Why Two Microservices Must Never Share Database Tables

It is tempting to spin up one PostgreSQL database and let `ariel-ledger-service` and `ariel-query-service` both query the `account_balances` table directly. **Don't do it!**

1. **Schema Lock-In**: If you rename a column in `Ledger`, `Query` crashes in production. You cannot deploy either service independently anymore.
2. **Traffic Contention**: A heavy merchant report scanning 5 million rows will lock buffers and slow down live 10-millisecond customer payments.

Instead, each microservice owns **its own private tables (or database instance)**. If Service B needs data owned by Service A, it either asks Service A via an API or subscribes to events that Service A publishes.

---

## 2. Setting Up PostgreSQL Safely: Flyway Over `ddl-auto=update`

Many beginner tutorials put `spring.jpa.hibernate.ddl-auto=update` in `application.yml`. That magic setting lets Hibernate guess how to alter your tables on startup—which works on day one, and **silently drops or misconfigures columns in production on day thirty**.

Professional Spring Boot services set `ddl-auto: validate` (or explicit versioned SQL) and use **Flyway** to track every schema change like Git commits (`V1__...sql`, `V2__...sql`).

Look at [`V1__init_ledger_and_outbox.sql`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/resources/db/migration/V1__init_ledger_and_outbox.sql) inside `ariel-ledger-service`:

```sql
CREATE TABLE IF NOT EXISTS account_balances (
    account_id VARCHAR(64) PRIMARY KEY,
    tenant_id  VARCHAR(64) NOT NULL,
    balance    DECIMAL(19, 4) NOT NULL,
    currency   VARCHAR(12) NOT NULL,
    version    BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    transaction_id    VARCHAR(64) PRIMARY KEY,
    correlation_id    VARCHAR(64) NOT NULL,
    tenant_id         VARCHAR(64) NOT NULL,
    account_id        VARCHAR(64) NOT NULL,
    counterparty_id   VARCHAR(64) NOT NULL,
    amount            DECIMAL(19, 4) NOT NULL,
    currency          VARCHAR(12) NOT NULL,
    region            VARCHAR(32) NOT NULL,
    risk_score        DOUBLE PRECISION NOT NULL,
    resulting_balance DECIMAL(19, 4) NOT NULL,
    committed_at      TIMESTAMP WITH TIME ZONE NOT NULL
);
```

Notice that **`version BIGINT`** column on `account_balances`! In [`AccountBalanceEntity.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/domain/AccountBalanceEntity.java), we annotate it with JPA's `@Version` (**Optimistic Locking**). If two payments try to modify the exact same account balance at the exact same millisecond, PostgreSQL runs `UPDATE account_balances SET balance = ?, version = version + 1 WHERE account_id = ? AND version = ?`. One succeeds; the second detects the version changed and avoids silently overwriting money!

---

## 3. The Distributed Transaction Problem (And Why Not "2-Phase Commit")

Now let's solve the multi-service puzzle. When Alice pays $50:
1. **`ariel-ingestion-service`** checks for duplicate clicks.
2. **`ariel-risk-engine`** checks for fraud.
3. **`ariel-ledger-service`** deducts $50 in PostgreSQL **AND** tells **`ariel-stream-processor`** (via Apache Kafka) to update merchant dashboards in ClickHouse and ScyllaDB.

### Why Can't We Just Use a Distributed Database Lock (2-Phase Commit / XA)?
Decades ago, systems tried **Two-Phase Commit (2PC)**: a central coordinator locked rows in Database A, Database B, and the Message Broker simultaneously, asked *"Everyone ready?"*, and only then committed.
- In cloud microservices, **2PC is an availability killer**. Locking hot rows across network hops balloons a `5ms` query into `200ms+`, and if *one* downstream service restarts, the entire checkout pipeline freezes waiting on locks.

### Why Does Naive Code Lose Data? (The "Dual-Write Bug")
When beginners avoid 2PC, they usually write code like this:

```java
// WARNING: Classic Beginner Bug ("Dual-Write")!
@Transactional
public void pay(LedgerEntryDto cmd) {
    ledgerRepository.save(entry);       // 1. Commits to PostgreSQL
    kafkaTemplate.send("topic", event); // 2. Sends to Kafka over the network
}
```

**What goes wrong?** Suppose PostgreSQL commits line 1, and **1 millisecond later** the container loses power or Kafka has a brief network blip before line 2 finishes.
- Alice's $50 was deducted in PostgreSQL...
- ...but the Kafka event **vanished forever**! Merchant dashboards, fraud velocity totals, and analytics are now permanently wrong.

---

## 4. How Project Ariel Guarantees Distributed Consistency

Instead of 2PC or unsafe dual-writes, Project Ariel combines **three simple, rock-solid building blocks** across the request lifecycle:

```text
 [1. Idempotency Guard]            [2. Single-DB Atomic Outbox TX]          [3. Verified Background Relay]
 Ingestion locks Idempotency-Key   Ledger saves in ONE PostgreSQL TX:       OutboxRelayWorker polls unpublished
 & runs Risk check BEFORE money ──►  • UPDATE account_balances (@Version) ──► outbox_events, sends to Kafka,
 is touched. If anything fails,      • INSERT INTO ledger_entries             WAITS for broker ack, then marks
 lock releases so retry is safe!     • INSERT INTO outbox_events              published = true!
```

### Guard 1: Pre-Checks + Idempotency Keys (Safe Retries)
Notice the order of operations in [`IngestionOrchestrationUseCase.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java):
- First, the client sends an `Idempotency-Key` header (a unique ID per checkout tap, like `order-9921`). If Alice's phone loses Wi-Fi and retries the exact same request, Ingestion recognizes `order-9921` and replays her original receipt instead of charging her twice!
- Second, we call `Risk Engine` (*read-only evaluation*) **before** touching `Ledger`. If Risk rejects the payment, no database balance was ever mutated, so nothing needs to be rolled back across services! *(Note: in workflows where Service A mutates state and Service B later rejects it, microservices run an explicit "undo" step called a **Compensating Saga**—e.g., issuing a refund command.)*

### Guard 2: The Transactional Outbox Pattern (Zero Dual-Write!)
Look inside [`LedgerCommandService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/main/java/io/ariel/ledger/service/LedgerCommandService.java) to see how `ariel-ledger-service` eliminates the Dual-Write Bug completely:

```java
@Transactional
public LedgerEntryDto commitTransaction(LedgerEntryDto command) {
    Instant now = Instant.now();

    // 1. Update Account Balance (protected by @Version optimistic lock)
    AccountBalanceEntity account = accountBalanceRepository.findById(command.accountId())
            .orElseGet(() -> new AccountBalanceEntity(
                    command.accountId(), command.tenantId(), BigDecimal.ZERO, command.currency(), now));
    BigDecimal newBalance = account.applyMovement(command.amount(), now);
    accountBalanceRepository.save(account);

    // 2. Save immutable Ledger Entry receipt
    LedgerEntryEntity entry = new LedgerEntryEntity(
            txId, command.correlationId(), command.tenantId(), command.accountId(),
            command.counterpartyId(), command.amount(), command.currency(),
            command.region(), command.riskScore(), newBalance, now);
    ledgerEntryRepository.save(entry);

    // 3. Stage an Outbox row in the EXACT SAME PostgreSQL transaction!
    outboxPublisher.stageEvent("LedgerTransaction", txId, "ariel.transactions.validated", eventPayload);

    return ...;
}
```

Here is the magic trick: **`outbox_events` is just another table inside Ledger's own PostgreSQL database!**
- Because steps 1, 2, and 3 all write to the **same** PostgreSQL database inside one `@Transactional` method (enforced with `Propagation.MANDATORY` in [`TransactionalOutboxPublisher.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/TransactionalOutboxPublisher.java)), PostgreSQL guarantees **100% ACID atomicity**.
- Either the balance update, the ledger entry, *and* the `outbox_events` row **all commit together**, or **all three roll back together**.

### Guard 3: At-Least-Once Relay Worker
A tiny background worker ([`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java)) continuously checks `SELECT * FROM outbox_events WHERE published = false`, publishes each event to Apache Kafka, **waits for Kafka to confirm it saved the message to disk**, and only then sets `published = true`.
- If Kafka is down for 10 seconds? No problem—the rows sit safely in PostgreSQL and automatically ship the moment Kafka comes back online!

---

## 5. Verify It Yourself with Integration Tests

Want to see the Ledger + Outbox atomic commit pass in real time without setting up PostgreSQL manually? Run these two test suites (they spin up an embedded H2 database in PostgreSQL-compatibility mode automatically):

```bash
./gradlew :libs:ariel-outbox-starter:test :services:ariel-ledger-service:test --no-daemon
```

Check out [`LedgerCommandServiceIntegrationTest.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ledger-service/src/test/java/io/ariel/ledger/service/LedgerCommandServiceIntegrationTest.java) to inspect how the test verifies that every balance update produces an exact matching row in `outbox_events`!

---

## Series Navigation & Where to Go Next

Now each microservice owns its own clean schema and guarantees cross-service data durability. Next, in **Part 4**, let's wire our microservices to talk to each other over the network—and answer a huge architectural question: **Why did we choose modern Spring HTTP (`@HttpExchange`) over gRPC?**

- **Previous in Series 0**: [<- Part 2 — Building Your First Spring Boot Microservice](./part-02-your-first-springboot-microservice.md)
- **Next in Series 0**: [Part 4 — How Microservices Talk: Why We Chose HTTP (`@HttpExchange`) Over gRPC, Timeouts & An API Gateway ->](./part-04-inter-service-http-vs-grpc-and-api-gateway.md)
- **Senior Companion Deep-Dive**: [Series 2, Part 4 — Distributed Reliability Without 2-Phase Commit: Idempotency, Optimistic Locking, Outbox & DLQs](../series-2-cloud-native-blueprint/part-04-distributed-reliability-without-2pc.md)
