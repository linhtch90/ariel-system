---
title: "Caching & Stream Processing for Beginners: Redis Speedups, Kafka Consumers & Dead-Letter Queues"
published: false
description: "Learn how to add caching with Caffeine and Redis, and how to build an Apache Kafka stream processor in Spring Boot with micro-batching and DLQs."
tags: beginners, springboot, kafka, java
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

In [Part 4](./part-04-inter-service-http-vs-grpc-and-api-gateway.md), we wired our synchronous HTTP fast path (`Gateway -> Ingestion -> Risk -> Ledger`). Alice gets her $50 payment receipt in ~13 milliseconds, and `ariel-ledger-service` stages a `ValidatedTransactionEvent` row in its Outbox table, which ships to **Apache Kafka**.

Now two exciting beginner questions arise:
1. **"How do we build a Stream Processing microservice that consumes events from Kafka without crashing on bad data or overwhelming analytics databases?"**
2. **"When thousands of merchants refresh their dashboards every second, how do we serve reads in under 1 millisecond using caching?"**

In **Part 5**, we will look inside **`ariel-stream-processor` (`:8084`)** and **`ariel-cache-starter`** in [**Project Ariel**](https://github.com/linhtch90/ariel-system) to learn stream processing and caching step by step.

{% github linhtch90/ariel-system %}

---

## 1. Apache Kafka in 60 Seconds (Topics, Partitions & Consumer Groups)

If you have never used **Apache Kafka** before, think of it as an **append-only, super-fast commit log on disk**:

```text
 Kafka Topic: "ariel.transactions.validated"
 ┌──────────────┬───────┬───────┬───────┬───────┐
 │ Partition 0  │ Event1│ Event4│ Event7│  ...  │──► Stream Processor Pod A ─┐
 ├──────────────┼───────┼───────┼───────┼───────┤                            ├─ Consumer Group:
 │ Partition 1  │ Event2│ Event5│ Event8│  ...  │──► Stream Processor Pod B ─┘  "ariel-stream-processor-group"
 └──────────────┴───────┴───────┴───────┴───────┘
```

Three terms are all you need to get started:
- **Topic** (`ariel.transactions.validated`): A named stream of events (like a category folder).
- **Partitions**: Kafka splits a topic into lanes (e.g., 12 partitions in [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml)). Events with the same key (like `transactionId` or `accountId`) land in the same lane in strict order.
- **Consumer Group** (`ariel-stream-processor-group`): If you run 3 pods of `ariel-stream-processor`, Kafka automatically divides the 12 partitions among your 3 pods (4 lanes each) so they process the stream **in parallel without duplicating work**!

---

## 2. How We Build Stream Processing (`ariel-stream-processor`)

Open [`ValidatedTransactionStreamProcessor.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessor.java). A production-ready Spring Boot stream processor does **four jobs** in a clean pipeline:

```text
 [Kafka Batch] ──► 1. Validate & Quarantine Bad JSON (DLQ)
                        │
                        ▼
                   2. Group Valid Events into Micro-Batches (100 rows)
                        │
                        ▼
                   3. Write Analytics Stores in Parallel (ClickHouse + ScyllaDB)
                        │
                        ▼
                   4. Update / Invalidate Redis Read Cache
```

### Step A: Consuming Batches with `@KafkaListener`
Instead of waking up and making 1 database network call per single event (which is slow at 20,000 events/sec), Spring Kafka can hand our listener a **`List<String>` batch** of arrived messages at once:

```java
@KafkaListener(
        topics = "ariel.transactions.validated",
        groupId = "ariel-stream-processor-group",
        autoStartup = "${ariel.stream.kafka-listener.auto-startup:false}"
)
public void onKafkaMessageBatch(List<String> rawJsonPayloads) {
    processRawBatch(rawJsonPayloads);
}
```

### Step B: Never Let a "Poison Pill" Freeze Your Stream (Dead-Letter Queues)
Here is a classic beginner trap: suppose someone accidentally publishes one malformed JSON string (`"{broken-json"`) to Kafka.
- If your `@KafkaListener` throws an unhandled exception, Kafka thinks your server failed—so it **retries that exact same broken message forever**, blocking every valid customer payment behind it!
- Engineers call an unparseable message a **Poison Pill**.

Look at how `processRawBatch(...)` isolates poison pills into a **Dead-Letter Queue (`ariel.dlq`)** so valid events keep flowing non-stop:

```java
List<ValidatedTransactionEvent> validEvents = new ArrayList<>(rawJsonPayloads.size());

for (String rawJson : rawJsonPayloads) {
    try {
        ValidatedTransactionEvent event = jsonMapper.readValue(rawJson, ValidatedTransactionEvent.class);
        if (event.transactionId() == null || event.tenantId() == null) {
            throw new IllegalArgumentException("Missing required transactionId or tenantId");
        }
        validEvents.add(event);
    } catch (Exception e) {
        // Quarantine the bad message into "ariel.dlq" for engineers to inspect later!
        routeToDeadLetterQueue(rawJson, e);
    }
}
```

### Step C: Micro-Batching & Parallel Sink Fan-Out
Analytical databases (like **ClickHouse** for fast `SUM()/AVG()` charts and **ScyllaDB** for account timelines) love bulk inserts of 100+ rows rather than 1-by-1 inserts.

In Java 25, we slice `validEvents` into fixed windows of 100 using **Stream Gatherers (`Gatherers.windowFixed`)** and write to all downstream stores **in parallel** on Virtual Threads using `StructuredTaskScope`:

```java
// 1. Slice stream into clean micro-batches of 100 events
List<List<ValidatedTransactionEvent>> microBatches = validEvents.stream()
        .gather(Gatherers.windowFixed(microBatchWindowSize))
        .toList();

// 2. Fan out each micro-batch concurrently with a 5-second safety timeout
private void fanOutMicroBatchInParallel(List<ValidatedTransactionEvent> microBatch) {
    try (var scope = StructuredTaskScope.open(
            StructuredTaskScope.Joiner.<Integer>awaitAllSuccessfulOrThrow(),
            cf -> cf.withName("polyglot-sink-fanout").withTimeout(Duration.ofSeconds(5)))) {

        scope.fork(() -> polyglotSink.writeScyllaTimeSeriesBatch(microBatch));
        scope.fork(() -> polyglotSink.writeClickHouseOlapBatch(microBatch));
        scope.fork(() -> polyglotSink.updateRedisAndInvalidateProjections(microBatch));

        scope.join();
    }
}
```

---

## 3. Caching Basics: Making Reads 100x Faster (Caffeine + Redis)

Notice that third parallel task above: `updateRedisAndInvalidateProjections(microBatch)`. Why do we need a cache?

When a merchant opens their dashboard (`GET /api/v1/analytics/tenants/tenant-acme/summary` on `ariel-query-service`), computing totals across millions of rows takes ~15–40 milliseconds. If 500 staff members hit refresh during a flash sale, running that same query 500 times a second wastes huge CPU.

In [`TwoTierNearCache.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/TwoTierNearCache.java), Project Ariel uses a **Two-Tier Cache**:

```text
 Request arrives at Query Service (:8085)
    │
    ├──► 1. Check L1 In-Memory Cache (Caffeine inside JVM RAM) ──► HIT? Return in <0.1 ms!
    │
    ├──► 2. Check L2 Shared Cache (Redis / Valkey over network) ──► HIT? Save to L1 & return in <1 ms!
    │
    └──► 3. MISS? Query Database once, store in Redis + Caffeine, and return!
```

And what happens when a new $50 payment arrives on the Kafka stream?
- `ariel-stream-processor` immediately tells **Redis Pub/Sub** *"Hey, `tenant-acme`'s summary just changed!"*
- Every running pod of `ariel-query-service` hears that broadcast ([`NearCacheInvalidationSubscriber.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-cache-starter/src/main/java/io/ariel/cache/NearCacheInvalidationSubscriber.java)) and evicts the old cached value so merchants never see stale numbers!

---

## 4. Test the Stream Processor & Cache on Your Laptop

Run the unit tests for both the two-tier cache and the stream processor (including a test proving that poison-pill JSON gets quarantined into `ariel.dlq` while valid events still reach ClickHouse and ScyllaDB!):

```bash
./gradlew :libs:ariel-cache-starter:test :services:ariel-stream-processor:test --no-daemon
```

Open [`ValidatedTransactionStreamProcessorTest.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/test/java/io/ariel/stream/processor/ValidatedTransactionStreamProcessorTest.java) to see how easy it is to test stream logic in pure JUnit 5 without even booting a Kafka cluster!

---

## Series Navigation & Where to Go Next

Real-time streaming handles continuous events one micro-batch at a time. Put simply, Kafka reacts *right now*.

**But what about jobs that must run on a schedule (like `00:15 UTC` midnight bank settlement) or crunch a 2-million-row partner CSV file?** In **Part 6**, we will learn how to build **Spring Batch 6 jobs** and how **timers & cron schedules** actually work in multi-pod microservices without accidentally running midnight jobs 3 times!

- **Previous in Series 0**: [<- Part 4 — How Microservices Talk: Why We Chose HTTP (`@HttpExchange`) Over gRPC](./part-04-inter-service-http-vs-grpc-and-api-gateway.md)
- **Next in Series 0**: [Part 6 — Batch Jobs & Timer Handling in Microservices: Spring Batch 6, `@Scheduled` Traps & Kubernetes `CronJob` ->](./part-06-batch-jobs-and-timer-handling.md)
- **Senior Companion Deep-Dive**: [Series 1, Part 2 — The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey Work as One](../series-1-anatomy-of-the-stack/part-02-sub-millisecond-edge-and-memory-layer.md)
