---
title: "Database & Wire I/O Performance Physics: SQL EXPLAIN Plans, 10.5x Batching & Keyset vs. OFFSET"
published: false
description: "Prove SQL index plans in CI, achieve 10.5x JDBC batching speedups with Java 25 Gatherers, and eliminate O(N^2) OFFSET degradation."
tags: performance, database, postgres, java
series: "Performance Engineering & JVM Profiling Lab"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

Once your JVM runs on Virtual Threads, `ScopedValue`, and Generational ZGC ([Parts 1–3](./part-01-coordinated-omission-open-loop-and-microbenchmarks.md)), **90% of remaining latency and throughput bottlenecks move out of Java and onto the database wire and B-Tree index pages**.

You can tune JVM flags for months and never rescue a batch service executing `LIMIT 1000 OFFSET 5000000` or sending `2,000` individual TCP round-trips per chunk.

In **Part 4**, we open [`DatabaseWireAndSqlPlanBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/DatabaseWireAndSqlPlanBenchmarkTest.java) inside [**Project Ariel**](https://github.com/linhtch90/ariel-system) to prove **four database and network wire optimizations** empirically—including automated `EXPLAIN` execution-plan assertions in CI!

{% github linhtch90/ariel-system %}

---

## 1. Wire Amplification: `10.5x` Faster Writes With `Gatherers.windowFixed` + `reWriteBatchedInserts`

Why is inserting `2,000` staged payout rows one-by-one inside a `for` loop slow? Count the TCP packets and parser invocations:
- **Unbatched (`2,000` `jdbcTemplate.update(...)` calls)**: `2,000` TCP round-trips ($\times 0.25\text{ms}$ network RTT = **`500ms` of pure wire wait!**) + `2,000` SQL statement parse/bind/execute cycles.
- **Windowed JDBC Batch (`Gatherers.windowFixed(1000)` + `batchUpdate`)**: Java 25 slices the stream into clean `1,000`-row windows ([`BatchJobOrchestrationService.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/service/BatchJobOrchestrationService.java)), and when PostgreSQL's JDBC driver URL includes **`?reWriteBatchedInserts=true`** ([`ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml)), `pgjdbc` rewrites `1,000` `INSERT VALUES (?)` calls into multi-row `INSERT VALUES (...), (...), (...)` packets—collapsing `1,000` network round-trips into **a handful of bulk TCP frames**!

Even against an in-process embedded SQL engine (zero TCP latency!), [`DatabaseWireAndSqlPlanBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/DatabaseWireAndSqlPlanBenchmarkTest.java) measures a **`10.5x` wall-clock speedup**:

```text
2,000 Rows Unbatched INSERT : 540.89 ms vs. Windowed Batch INSERT: 51.72 ms (10.5x speedup)
```

We apply the exact same wire-amplification law across every analytical store in `ariel-stream-processor`:
- **ClickHouse ([`ClickHouseHttpSinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ClickHouseHttpSinkClient.java))**: Streams 100-event newline-delimited `FORMAT JSONEachRow` payloads in one HTTP `POST` so ClickHouse writes **1 immutable `MergeTree` part per micro-batch** instead of triggering `Too many parts (300)` merge storms.
- **ScyllaDB ([`ScyllaCqlTelemetrySinkClient.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-stream-processor/src/main/java/io/ariel/stream/sink/ScyllaCqlTelemetrySinkClient.java))**: Groups rows sharing the same partition key `(tenant_id, bucket_day)` into a single-partition **`UNLOGGED BATCH`** CQL frame—routing directly to the owning ScyllaDB shard with zero cross-node coordinator tax!

---

## 2. Why SQL `OFFSET` Is $O(N^2)$ Poison (And Proving Keyset Seek via `EXPLAIN`)

When paginating through `5,000,000` staged batch rows in `1,000`-row chunks (`5,000` pages):
- **`LIMIT 1000 OFFSET 4000000`** cannot jump directly to row `4,000,000` in a B-Tree index because MVCC dead tuples and variable row visibility prevent constant-offset arithmetic. PostgreSQL **must walk and discard `4,000,000` index/heap entries** just to hand you `1,000` rows! Across all $P$ pages, total rows scanned grows quadratically:
  $$\sum_{p=1}^{P} (p \times 1000) = O(N^2)$$
- **Keyset Seek ([`KeysetStagingItemReader.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-batch-processor/src/main/java/io/ariel/batch/job/KeysetStagingItemReader.java))** remembers the last seen monotonic `item_seq` (`lastSeenSeq`) and queries:

```sql
SELECT item_seq, item_id, amount
FROM batch_staging_items
WHERE batch_id = ? AND partition_bucket = ? AND item_seq > ?
ORDER BY item_seq ASC
FETCH FIRST ? ROWS ONLY
```

Backed by composite B-Tree index `idx_staging_keyset_seek (batch_id, partition_bucket, item_seq)`, PostgreSQL traverses 3–4 B-Tree levels ($O(\log N)$) directly to `item_seq > lastSeenSeq` and reads `1,000` sequential leaf entries. **Page #5,000 is just as fast (`<1ms`) as Page #1!**

### Gating SQL Execution Plans in Automated CI Tests

How do you prevent a well-meaning developer from tweaking a `WHERE` or `ORDER BY` clause and silently turning an $O(\log N)$ index seek back into a `Seq Scan` + `Sort`? **Assert `EXPLAIN` right inside JUnit 5!**

In [`DatabaseWireAndSqlPlanBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/DatabaseWireAndSqlPlanBenchmarkTest.java), we run `EXPLAIN` on our keyset query and assert the optimizer chooses `IDX_STAGING_KEYSET_SEEK` with zero `tableScan`:

```text
EXPLAIN Keyset Seek Plan   : SELECT "ITEM_SEQ", "ITEM_ID", "AMOUNT" FROM "PUBLIC"."BATCH_STAGING_ITEMS"
                             /* PUBLIC.IDX_STAGING_KEYSET_SEEK: ITEM_SEQ > ?3 AND BATCH_ID = ?1 AND PARTITION_BUCKET = ?2 */
Deep Pages (Rows 15k..20k) : Keyset Seek = 63,249.8 µs | OFFSET Scan = 168,917.7 µs (2.67x faster already at 15k rows!)
```

Against a live PostgreSQL 17 container (`docker compose up -d postgres`), performance engineers also run **`EXPLAIN (ANALYZE, BUFFERS)`** to audit physical shared-buffer hits vs. disk reads:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM outbox_events
WHERE published = false
ORDER BY created_at ASC
LIMIT 100
FOR UPDATE SKIP LOCKED;
```

Look for two things in PostgreSQL's `EXPLAIN (ANALYZE, BUFFERS)` output:
1. **`Index Scan using idx_outbox_unpublished`** (partial or composite index on `(published, created_at)` so already-published historical rows are never scanned!).
2. **`Buffers: shared hit=...`** with minimal `read=...` (confirming hot working-set pages stay resident in PostgreSQL `shared_buffers`).

---

## 3. Lock-Free Multi-Pod Concurrency: `@Version` vs. `FOR UPDATE` vs. `SKIP LOCKED`

Notice how Project Ariel deliberately picks **three different database concurrency primitives** depending on contention physics:

| Table | Concurrency Primitive | Why This Exact Choice Wins Under Load |
| :--- | :--- | :--- |
| **`account_balances`** | **Optimistic `@Version`** (`WHERE version = ?`) | Most checkouts hit distinct customer accounts; holding pessimistic row locks across network/Java code serializes HikariCP connections. |
| **`outbox_events`** | **`FOR UPDATE SKIP LOCKED`** (`timeout = -2`) | 10 Ledger pods intentionally poll the *exact same queue* (`published = false`); `SKIP LOCKED` gives each pod a disjoint 100-row slice with **0ms lock wait**! |
| **`ledger_entries`** | **Append-Only `INSERT`** (Immutable PK) | Zero `UPDATE` lock contention and zero MVCC dead-tuple bloat (`autovacuum` friendly!). |

---

## Series Navigation

- **Previous in Series 4**: [<- Part 3 — Sub-Millisecond Memory Physics: Generational ZGC & Java 25 AppCDS](./part-03-generational-zgc-heap-headroom-and-appcds.md)
- **Next in Series 4**: [Part 5 — Queueing Theory & The Universal Scalability Law: Finding Your System's Exact Saturation Knee ->](./part-05-queueing-theory-usl-and-saturation-knees.md)
