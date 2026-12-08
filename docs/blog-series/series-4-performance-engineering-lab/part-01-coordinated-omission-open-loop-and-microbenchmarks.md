---
title: "Benchmarking Without Lying to Yourself: Coordinated Omission, Open-Loop k6 & HdrHistogram P99.99"
published: false
description: "Why 90% of load tests hide 45ms tail stalls: proving Coordinated Omission in Java 25 with HdrHistogram, JIT-safe microbenchmarks, and open-loop k6."
tags: performance, java, testing, benchmarks
series: "Performance Engineering & JVM Profiling Lab"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

Ninety percent of published microservice benchmarks accidentally lie about tail latency.

An engineering team spins up 64 client worker threads, puts a `while` loop or `Semaphore(64)` around HTTP requests, measures `long start = System.nanoTime()` right before each call, and celebrates a **`1.14 ms P99`** chart. Two weeks later in production, real customers complain of **45-millisecond to multi-second checkout stalls**—at the exact same average RPS!

What happened? The load generator fell victim to **Gil Tene's Coordinated Omission**—colluding with the server by politely pausing new arrivals whenever a worker stalled, and measuring *service time* instead of *queueing time + service time*.

Welcome to **Part 1** of *Performance Engineering & JVM Profiling Lab*, a 5-part empirical performance series built inside [**Project Ariel**](https://github.com/linhtch90/ariel-system) (Java 25 LTS, Spring Boot 4.1.2, Generational ZGC). Every article in this series is backed by an executable benchmark or JDK Flight Recorder (`.jfr`) suite you can run on your own machine in 20 seconds.

{% github linhtch90/ariel-system %}

---

## 1. Closed-Loop vs. Open-Loop Load: The Physics of Coordinated Omission

Real payment traffic is an **Open-Loop Poisson Process**: Alice taps "Pay $42.00" at `12:00:00.250` whether your server is healthy or currently frozen in a `25ms` NVMe `fsync` hiccup.

Look at the difference between how naive load tests measure latency versus what customers actually experience:

```text
 Scheduled Arrivals (4,000 RPS = 1 req every 250 µs):
   Req #1000   Req #1001   Req #1002   Req #1003 ... Req #1080
      │           │           │           │             │
      ▼           ▼           ▼           ▼             ▼
 ─────[=========== 25ms Stall ============][0.1ms][0.1ms][0.1ms]─────► Time

 • Naive Closed-Loop Generator (4 worker permits, timer inside semaphore):
   Workers #1..#4 stall for 25ms. NO NEW REQUESTS ARE SENT during the 25ms freeze!
   Once the stall ends, requests #1004..#2000 zip through at 0.1ms each.
   Only 8 out of 2,000 requests (0.4%) saw 25ms ──► Reported P99 = 1.14 ms! (A LIE!)

 • True Open-Loop Reality (Timer starts at scheduled arrival timestamp):
   100 requests arrived DURING that 25ms freeze and queued up behind it!
   100+ out of 2,000 requests (>5% of users!) waited 25ms..50ms ──► True P99 = 45.54 ms!
```

---

## 2. Proving Coordinated Omission in Code (`HdrHistogram` `2.2.2`)

Instead of trusting hand-wavy theory, open [`OpenLoopCoordinatedOmissionBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/OpenLoopCoordinatedOmissionBenchmarkTest.java). We fire `2,000` payment transactions at an open-loop arrival schedule (`1 arrival every 250 µs` = `4,000 RPS`), inject a realistic `25ms` downstream stall across just **8 requests** (`0.4%` of traffic), and record **three** histograms simultaneously using `org.HdrHistogram.ConcurrentHistogram` (`3` significant value digits, `1 µs` to `10s` dynamic range):

1. **`closedLoopRaw`**: Starts `serviceStartNanos` *after* acquiring the worker permit (measuring only service time).
2. **`coCorrected`**: Applies Gil Tene's mathematical correction `closedLoopRaw.copyCorrectedForCoordinatedOmission(expectedIntervalMicros)`—which backfills the missing phantom samples that *would* have arrived during any stall exceeding the expected interval!
3. **`openLoopTrue`**: Measures wall-clock duration from `scheduledArrivalNanos` (when the customer actually tapped "Pay") to final receipt completion.

```java
long waitNanos = scheduledArrivalNanos - System.nanoTime();
if (waitNanos > 0) {
    LockSupport.parkNanos(waitNanos);
}

singleWorkerBottleneck.acquire();
try {
    long serviceStartNanos = System.nanoTime();
    return RequestContextHolder.callWith(ctx, () -> {
        TransactionReceipt receipt = ingestionUseCase.processTransaction(cmd);
        long nowNanos = System.nanoTime();
        closedLoopRaw.recordValue(Math.max(1L, (nowNanos - serviceStartNanos) / 1_000L));
        openLoopTrue.recordValue(Math.max(1L, (nowNanos - scheduledArrivalNanos) / 1_000L));
        return receipt;
    });
} finally {
    singleWorkerBottleneck.release();
}
```

### Live Measured Output on OpenJDK 25 (`-XX:+UseZGC`)

Run `./gradlew :tests:ariel-load-and-chaos-tests:test --tests "*OpenLoopCoordinatedOmissionBenchmarkTest"` and inspect the percentile table:

```text
=== HDRHISTOGRAM TAIL-LATENCY SPECTRUM (Closed-Loop Fallacy vs. Open-Loop Reality) ===
Metric   | Naive Closed-Loop (ms) | CO-Corrected Hdr (ms) | True Open-Loop Arrival (ms)
P50.00   |                  0.103 |                 0.107 |                       0.211
P95.00   |                  0.238 |                12.183 |                      29.007
P99.00   |                  1.140 |                23.183 |                      45.535
P99.90   |                 25.375 |                25.375 |                      49.663
P99.99   |                 25.679 |                25.679 |                      50.015
MAX      |                 25.679 |                25.679 |                      50.015
```

Look at **`P95` and `P99`**:
- The naive closed-loop test reports **`P95 = 0.238 ms`** and **`P99 = 1.140 ms`**—falsely certifying a `<15ms P99` SLA!
- True open-loop measurement reveals **`P95 = 29.007 ms`** and **`P99 = 45.535 ms`**—a **`40x` hidden tail-latency error** caused purely by starting the stopwatch on the wrong side of the queue!

> **Performance Engineering Rule #1**: Never stop at `P95` or `P99`, and never start your latency timer downstream of a client concurrency semaphore. Always report **`P50 / P95 / P99 / P99.9 / P99.99 / Max`** under an **Open-Loop Arrival Schedule**.

---

## 3. Fixing External HTTP Load Generators: Open-Loop Grafana k6

Most Grafana `k6` scripts online use `stages` with fixed Virtual Users and `sleep(0.01)`—which is a **closed-loop** generator! If your API slows down from `5ms` to `100ms`, a VU-based k6 script automatically throttles its request rate down by `10x` to help your server recover.

In [`tests/k6/ariel-scale-and-chaos.js`](https://github.com/linhtch90/ariel-system/blob/main/tests/k6/ariel-scale-and-chaos.js), we enforce true open-loop load using k6's **`ramping-arrival-rate`** executor, expose `p(99.9)`, and assert `dropped_iterations == 0` (proving the load generator itself never ran out of VUs to maintain the arrival schedule):

```javascript
export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'p(99.9)', 'max'],
  scenarios: {
    open_loop_payment_arrivals: {
      executor: 'ramping-arrival-rate',
      startRate: 200,
      timeUnit: '1s',
      preAllocatedVUs: 250,
      maxVUs: 2000,
      stages: [
        { duration: '30s', target: 1000 },  // 1,000 arrivals/sec warmup
        { duration: '1m',  target: 10000 }, // 10,000 arrivals/sec burst (HPA + KEDA)
        { duration: '2m',  target: 10000 }, // Sustained peak (zero Coordinated Omission)
        { duration: '30s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<10', 'p(99)<15', 'p(99.9)<35'],
    http_req_failed: ['rate<0.01'],
    dropped_iterations: ['count==0'],
  },
};
```

---

## 4. Microbenchmark Hygiene: C2 Warmup & Preventing Dead-Code Elimination

When measuring sub-microsecond JVM primitives—such as Java 25 `ScopedValue` binding or Jackson 3 `JsonMapper` `record` serialization—naive loops routinely produce nonsense because HotSpot's C2 JIT compiler notices the computed return value is unused and **deletes the entire loop body (Dead-Code Elimination)**.

While multi-fork **JMH (`@Benchmark` + `Blackhole`)** is the gold standard for isolated microbenchmark suites, whenever you embed regression microbenchmarks inside fast CI suites (like `microbenchmarksScopedValueVsInheritableThreadLocalAndJackson3RecordThroughput` in [`OpenLoopCoordinatedOmissionBenchmarkTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/OpenLoopCoordinatedOmissionBenchmarkTest.java)), enforce three non-negotiable rules:
1. **Separate C2 Warmup Phase**: Run thousands of unmeasured iterations first so tier-4 C2 compilation and On-Stack Replacement (OSR) stabilize before `System.nanoTime()`.
2. **Volatile Sink (`BLACKHOLE`)**: Assign every computed result to a `private static volatile Object BLACKHOLE;` field so C2 cannot prove the computation side-effect-free.
3. **Verify Realistic Allocation Shapes**: On OpenJDK 25, our warmed loop clocks `ScopedValue` lexical bind + lookup at **`~248.9 ns/op`** (with $O(1)$ zero-copy child Virtual Thread sharing, independent of map size!) and Jackson 3 (`tools.jackson.databind.json.JsonMapper`) full `TransactionCommand` record serialize + deserialize round-trips at **`11.56 µs/op` (`86,519 round-trips/sec` on a single thread)**—proving JSON serialization consumes `< 1%` of a `15,000 µs` (`15ms`) payment latency budget!

---

## Run the Lab Yourself

Execute all four suites in Project Ariel's Performance Engineering Lab in one command:

```bash
bash .agents/skills/resilience-and-scaling-audit/scripts/run-perf-engineering-lab.sh
```

---

## Series Navigation

- **Next in Series 4**: [Part 2 — Java 25 JFR Profiling & Flame Graphs: Catching Virtual Thread Pinning & Heap Hotspots in CI ->](./part-02-java25-jfr-profiling-pinning-and-flamegraphs.md)
- **Master Syllabus**: [`01-mastery-curriculum-and-staff-study-guide.md`](../01-mastery-curriculum-and-staff-study-guide.md)
