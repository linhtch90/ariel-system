---
title: "Batch Jobs & Timers in Microservices: Spring Batch 6, @Scheduled Traps & Kubernetes CronJobs"
published: false
description: "Learn when to use batch vs streaming, how Spring Batch 6 processes millions of rows, and how to handle scheduled timers safely across multiple pods."
tags: beginners, springboot, java, kubernetes
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

In [Part 5](./part-05-caching-and-kafka-stream-processing.md), we built a real-time Kafka stream processor that reacts to payments within milliseconds.

Beginners often ask: **"If we already have Kafka streaming, why do companies still need Batch Jobs and Timers?"**

And right after that comes a classic trap that bites almost every developer the first time they deploy multiple instances of a Spring Boot microservice:
> **"I put `@Scheduled(cron = "0 15 0 * * *")` on a midnight job, deployed 3 replicas of my service for high availability... and at 00:15 AM all 3 pods ran the job at the exact same time and paid merchants triple!"**

In **Part 6**, we will explore **`ariel-batch-processor` (`:8086`)** in [**Project Ariel**](https://github.com/linhtch90/ariel-system) to understand:
1. When to use **Batch Processing** vs. **Stream Processing**.
2. How **Spring Batch 6** crunches millions of rows safely with checkpoints and fault-tolerant skips.
3. The **two safe ways to handle Timers & Schedules** in distributed microservices (`@Scheduled` + `SKIP LOCKED` vs. external **Kubernetes `CronJob`**).

{% github linhtch90/ariel-system %}

---

## 1. Streaming vs. Batch: When Do You Need Each?

Think of **Stream Processing** like a continuous airport baggage conveyor belt, and **Batch Processing** like a cargo freight plane that departs at a scheduled cutoff time once every night:

| Job in Project Ariel | Stream or Batch? | Why? |
| :--- | :---: | :--- |
| **Live Fraud Velocity & Merchant Charts** | **Stream** (`:8084`) | Needs sub-second updates as each card swipe occurs. |
| **1,000,000-Row Partner Payout Upload** | **Batch** (`:8086` — `bulkTransactionIngestionJob`) | Arrives all at once as a huge bounded dataset; needs progress tracking, chunk commits, and a report of any bad rows. |
| **End-of-Day (`00:15 UTC`) Accounting Cutoff** | **Batch** (`:8086` — `dailySettlementReconciliationJob`) | Accounting books close on a fixed daily timer across the *entire* day's finalized ledger. |
| **Pruning Old Published Outbox Rows** | **Batch** (`:8086` — `outboxHousekeepingJob`) | Periodic background database cleanup so active tables stay small and fast. |

Notice *where* these batch jobs live: in their own dedicated microservice (**`ariel-batch-processor` on `:8086`**) pointed at a read replica / bounded connection pool! That way, crunching 2 million rows at midnight uses **zero CPU and zero RAM** on the live `:8081`–`:8083` checkout pods.

---

## 2. How Spring Batch 6 Works (`Reader -> Processor -> Writer`)

If a beginner writes a `for` loop to insert 1,000,000 rows in one giant `@Transactional` method, two awful things happen:
1. PostgreSQL holds 1,000,000 row locks in memory until the JVM runs out of RAM.
2. If row `#999,998` has a typo or the server restarts, **all 999,997 previous rows roll back to zero!**

**Spring Batch 6** ([`ArielBatchJobsConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/ArielBatchJobsConfig.java)) solves both problems using **Chunk-Oriented Processing**:

```text
  [1,000,000 Staged Rows Split Across 8 Virtual-Thread Partitions]
         │
         ▼  Loop in Chunks of 1,000 rows:
  ┌──────────────────────────────────────────────────────────────────┐
  │ 1. ItemReader    (KeysetStagingItemReader: reads next 1,000 rows)│
  │ 2. ItemProcessor (BulkTransactionItemProcessor: validates rules) │
  │ 3. ItemWriter    (JdbcBatchItemWriter: bulk-upserts 1,000 rows)  │
  └──────────────────────┬───────────────────────────────────────────┘
                         ▼
         Commit Chunk + Save Checkpoint ("lastSeenSeq = 45,000")!
         (Bad rows? Skip & quarantine into batch_dead_letters!)
```

Look at what Spring Batch gives us out of the box in `ArielBatchJobsConfig`:
- **Small Safe Chunks (`1,000` items)**: Memory stays flat whether the file has 10,000 rows or 50,000,000 rows.
- **Checkpointed Restarts**: After every 1,000-row commit, [`KeysetStagingItemReader.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java) saves `lastSeenSeq` into Spring Batch's metadata table. If a server restarts halfway through, restarting the job picks up right at row `501,000` instead of starting over!
- **Fault-Tolerant Skips**: Configured with `.faultTolerant().skip(CorruptBatchItemException.class)`, one bad row does not abort the whole file—[`BatchDeadLetterSkipListener.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/BatchDeadLetterSkipListener.java) records the bad row in `batch_dead_letters` (using `PROPAGATION_REQUIRES_NEW`) and keeps processing!

---

## 3. How to Handle Timers Safely Across Multiple Microservice Pods

Now let's solve the **Multi-Pod Timer Trap**! In production, you almost always run **2 or more pods** of every microservice so your app stays online if one server dies.

Project Ariel has **two kinds of timers**, and it deliberately uses a different pattern for each:

### Timer Pattern 1: Sub-Second Polling Loops (`@Scheduled` + `FOR UPDATE SKIP LOCKED`)
Remember our Outbox Relay ([`OutboxRelayWorker.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxRelayWorker.java)) from Part 3? Every 500 milliseconds, it checks for unpublished Outbox events:

```java
@Scheduled(
        initialDelayString = "${ariel.outbox.initial-delay-ms:2000}",
        fixedDelayString = "${ariel.outbox.poll-interval-ms:500}"
)
@Transactional
public int relayPendingBatch() {
    List<OutboxEventEntity> batch = outboxRepository.lockNextUnpublishedBatch(PageRequest.of(0, 100));
    // ... send to Kafka & mark published ...
}
```

**Why don't 3 Ledger pods send the same 100 events 3 times?**
1. First, we use **`fixedDelayString`** (wait 500ms *after* the previous run finishes), never `fixedRate` (which can pile up overlapping runs if Kafka slows down).
2. Second, `lockNextUnpublishedBatch` uses PostgreSQL's **`SELECT ... FOR UPDATE SKIP LOCKED`** ([`OutboxEventRepository.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-outbox-starter/src/main/java/io/ariel/outbox/OutboxEventRepository.java)). When Pod A locks rows `1..100`, Pod B queries at the same instant, **automatically skips rows `1..100` without waiting**, and grabs rows `101..200`! Both pods share the work safely at full speed.

### Timer Pattern 2: Daily Scheduled Jobs (`00:15 UTC` Cutoff -> External Kubernetes `CronJob`!)
What about our daily settlement job (`dailySettlementReconciliationJob`), which must run **once a day at `00:15 UTC`**?

Notice that **`ariel-batch-processor` does NOT use `@Scheduled(cron = ...)` inside Java!** Why?
- Because inside Java, every running pod has its own clock. If 2 batch pods are running, both clocks hit `00:15:00` and try to launch the job simultaneously.
- Even worse: if you embed timers inside Java, you cannot pause or reschedule a cron timer during an incident without recompiling and redeploying your microservice!

Instead, Project Ariel follows the **Cloud-Native External Timer Pattern**:
1. **The Microservice exposes an idempotent HTTP trigger** (`POST /api/v1/batch/jobs/launch` in [`BatchJobController.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/web/BatchJobController.java)) backed by Spring Batch's PostgreSQL `JobRepository` (which tracks job parameters like `settlementDate=2026-12-07` so duplicate launches for the same completed day are rejected or safely handled).
2. **Kubernetes owns the single cluster-wide timer** using a **`CronJob`** manifest! Look at [`deploy/k8s/ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml):

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: ariel-eod-settlement-reconciliation
  namespace: ariel-prod
spec:
  schedule: "15 0 * * *"          # Fires once daily at 00:15 UTC
  concurrencyPolicy: Forbid       # Never start a new run if yesterday's run is still active!
  successfulJobsHistoryLimit: 7
  failedJobsHistoryLimit: 3
  jobTemplate:
    spec:
      backoffLimit: 2             # Automatically retries up to 2 times on transient network failure
      template:
        spec:
          restartPolicy: OnFailure
          containers:
            - name: trigger-eod-settlement
              image: curlimages/curl:8.10.1
              args:
                - "-sSf"
                - "-X"
                - "POST"
                - "http://ariel-batch-processor.ariel-prod.svc.cluster.local:8086/api/v1/batch/jobs/launch"
                - "-H"
                - "Content-Type: application/json"
                - "-d"
                - '{"jobName":"dailySettlementReconciliationJob","partitionCount":8,"chunkSize":1000}'
```

Look how clean that is:
- **Exactly one timer across the whole cluster** (`concurrencyPolicy: Forbid`).
- **On-demand manual launches**: During development—or if operations needs to re-run settlement for a date—you trigger the exact same REST endpoint with `curl`! *(Alternative note: if you aren't on Kubernetes yet and *must* use `@Scheduled(cron = ...)` in Java across multiple VMs, pair it with a distributed lock library like **ShedLock** backed by PostgreSQL or Redis so only one VM wins the timer lock.)*

---

## 4. Run a Batch Job Yourself Right Now

Test all three Spring Batch 6 jobs (including multi-partition Virtual Thread execution, keyset pagination, dead-letter skips, and daily settlement reconciliation) with one Gradle command:

```bash
./gradlew :services:ariel-batch-processor:test --no-daemon
```

Or boot `ariel-batch-processor` (`./gradlew :services:ariel-batch-processor:bootRun`) and trigger the daily settlement job manually just like the Kubernetes `CronJob` does:

```bash
curl -s -X POST http://localhost:8086/api/v1/batch/jobs/launch \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: tenant-acme" \
  -d '{
    "jobName": "dailySettlementReconciliationJob",
    "settlementDate": "2026-12-07",
    "partitionCount": 8,
    "chunkSize": 1000
  }'
```

---

## Series Navigation & Where to Go Next

We now have 7 cooperating microservices handling live HTTP checkouts, Kafka streams, and scheduled Spring Batch jobs!

**Wait—how do you actually SEE what is happening inside 7 running microservices?** How do you check CPU, request latency (`P99`), error rates, circuit breakers, and health checks on a real dashboard? In **Part 7**, we will set up our complete **Monitoring Stack (Actuator, Micrometer, OpenTelemetry, Prometheus & Grafana)** and wire it into every service!

- **Previous in Series 0**: [<- Part 5 — Caching & Stream Processing for Beginners](./part-05-caching-and-kafka-stream-processing.md)
- **Next in Series 0**: [Part 7 — Monitoring Microservices from Scratch: Setting Up Actuator, Micrometer, OpenTelemetry, Prometheus & Grafana ->](./part-07-monitoring-setup-prometheus-otel-grafana.md)
- **Senior Companion Deep-Dive**: [Series 3, Part 4 — 22,300+ Records/Sec in Pure Java: Partitioned Spring Batch 6 on Virtual Threads + $O(1)$ Keyset Seek](../series-3-java25-and-springboot4/part-04-spring-batch-6-virtual-threads-keyset-seek.md)
