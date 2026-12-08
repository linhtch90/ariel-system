---
title: "Java 25 JFR Profiling & Flame Graphs: Catching Virtual Thread Pinning & Heap Hotspots in CI"
published: false
description: "Turn JDK Flight Recorder (JFR) into an automated CI gate on Java 25—and read the real JFR trace where cold classloading pinned 884 Virtual Threads."
tags: performance, java, springboot, devops
series: "Performance Engineering & JVM Profiling Lab"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

In [Part 1](./part-01-coordinated-omission-open-loop-and-microbenchmarks.md), we learned how to measure tail latency honestly up to `P99.99` without Coordinated Omission. Once an open-loop benchmark reveals a `45ms` tail spike, the real performance engineering begins:

**"Which exact stack frame—CPU instruction, lock monitor, carrier-thread pin, or heap allocation—caused that stall?"**

Guessing and randomly rewriting code is the #1 anti-pattern in performance tuning. In **Part 2**, we apply **Brendan Gregg's USE Method** (*Utilization, Saturation, Errors*) to the Java 25 JVM using **programmatic JDK Flight Recorder (`jdk.jfr`)** inside [**Project Ariel**](https://github.com/linhtch90/ariel-system)—and walk through a **real JFR investigative discovery** where cold classloading and Jackson 3 introspection triggered **`884` `jdk.VirtualThreadPinned` events** before warmup dropped steady-state pinning to **`0`**!

{% github linhtch90/ariel-system %}

---

## 1. Why JDK Flight Recorder (JFR) Belongs Inside Automated CI Tests

Most teams treat profiling as an emergency manual ritual during a production outage. Yet OpenJDK 25 ships **`jdk.jfr.Recording`** and **`jdk.jfr.consumer.RecordingFile`** directly in the standard library with **`< 1%` runtime overhead** (because JFR hooks straight into HotSpot VM TLAB allocation paths and safepoint-free ring buffers rather than bytecode-instrumenting every method).

In [`Java25JfrAndZgcProfilingLabTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/Java25JfrAndZgcProfilingLabTest.java), we turn JFR into an **automated CI regression gate** across `5,000` concurrent Virtual Thread payment transactions:

```java
try (Recording recording = new Recording()) {
    recording.setName("ariel-java25-fastpath-steady-state");
    recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(1));
    recording.enable("jdk.VirtualThreadSubmitFailed");
    recording.enable("jdk.ObjectAllocationSample").with("throttle", "300/s");
    recording.enable("jdk.GarbageCollection");
    recording.enable("jdk.ZAllocationStall");
    recording.enable("jdk.CPULoad").withPeriod(Duration.ofMillis(250));

    recording.start();
    // ... execute 5,000 concurrent Virtual Thread payment transactions ...
    recording.stop();
    recording.dump(jfrFile);
}
```

Then we parse `RecordingFile.readAllEvents(jfrFile)` right inside JUnit 5 and **fail the build** if a future pull request introduces a single steady-state `jdk.VirtualThreadPinned`, `jdk.VirtualThreadSubmitFailed`, or `jdk.ZAllocationStall` event!

---

## 2. Real JFR Forensic Case Study: The Cold-Start `884`-Event Pinning Storm

Wait—didn't **JEP 491** in Java 24/25 eliminate Virtual Thread pinning inside `synchronized` blocks?

**Mostly—for pure Java `synchronized` monitors—but NOT for VM native frames or native classloader locks!** Look at what happened when we first ran `Java25JfrAndZgcProfilingLabTest` with **`0` warmup iterations** and `withThreshold(Duration.ZERO)`, slamming 64 concurrent Virtual Threads into a cold JVM:

```text
VirtualThreadPinned Events : 884 (Target: 0)  <-- BUILD FAILED!
```

Instead of guessing, we ran OpenJDK 25's `jfr print` CLI directly against the captured `.jfr` artifact:

```bash
jfr print --events jdk.VirtualThreadPinned --stack-depth 10 \
  tests/ariel-load-and-chaos-tests/build/jfr/ariel-fastpath-java25-profile.jfr
```

Here is the exact stack trace JFR handed back:

```text
jdk.VirtualThreadPinned {
  startTime = 02:33:42.172
  duration = 0.254 ms
  blockingOperation = "Contended monitor enter"
  pinnedReason = "Freeze or preempt failed (2)"
  carrierThread = "ForkJoinPool-1-worker-6"
  stackTrace = [
    jdk.internal.loader.BuiltinClassLoader.loadClassOrNull(String, boolean) line: 590
    jdk.internal.loader.BuiltinClassLoader.loadClass(String, boolean) line: 578
    java.lang.ClassLoader.loadClass(String) line: 490
    ...
    tools.jackson.databind.SerializationContext._createAndCacheUntypedSerializer(Class, JavaType) line: 990
  ]
}
```

### Diagnosis & Production Lesson
Look at `pinnedReason = "Freeze or preempt failed (2)"` inside `BuiltinClassLoader.loadClassOrNull`:
- When a fresh pod boots cold during a Black Friday Kubernetes HPA scale-out and immediately receives 64 simultaneous HTTP requests on Virtual Threads, **all 64 Virtual Threads race to resolve unloaded classes and build Jackson 3's reflection `BeanSerializer` cache at the exact same millisecond**.
- Because `ClassLoader` resolution crosses a VM C++ frame boundary, HotSpot cannot unmount the Virtual Thread continuation while waiting on the classloader lock—temporarily **pinning** carrier threads for `0.08–2.80 ms`!
- Once classes are loaded and `JsonMapper`'s serializer cache is populated (after our 250-request warmup—or pre-archived in production via **Java 25 AppCDS** in [`Dockerfile.java25-cds`](https://github.com/linhtch90/ariel-system/blob/main/deploy/docker/Dockerfile.java25-cds)!), re-running the exact same `5,000`-transaction JFR profile yields:

```text
=== JAVA 25 JDK FLIGHT RECORDER (JFR) & GENERATIONAL ZGC STEADY-STATE PROFILE ===
Total JFR Events Captured      : 121
VirtualThreadPinned Events     : 0 (Target: 0)
VirtualThreadSubmitFailed      : 0 (Target: 0)
Generational ZGC Stall Events  : 0 (Target: 0)
GC Cycles Observed / Max Pause : 0 cycles / 0.000 ms
Top Fast-Path Heap Allocator   : jdk.internal.vm.StackChunk (~16513 KB sampled weight)
Top Fast-Path Heap Allocator   : tools.jackson.core.json.WriterBasedJsonGenerator (~8923 KB sampled weight)
Top Fast-Path Heap Allocator   : [B (~4595 KB sampled weight)
Top Fast-Path Heap Allocator   : tools.jackson.core.json.JsonWriteContext (~4200 KB sampled weight)
Top Fast-Path Heap Allocator   : java.lang.VirtualThread$VThreadContinuation (~3060 KB sampled weight)
```

**`884` pins $\rightarrow$ `0` pins.** You could stare at application source code for a week and never see a single `synchronized` keyword or native call—yet JFR pinpointed the exact VM-level cold-start interaction in 10 seconds.

---

## 3. Reading the Heap Allocation Profile & Flame Graphs

Look closely at the **Top 5 Fast-Path Heap Allocators** reported by `jdk.ObjectAllocationSample` above:
1. **`jdk.internal.vm.StackChunk` & `VThreadContinuation`**: Virtual Thread stack chunks copied onto the Java heap when unmounting/forking `StructuredTaskScope` tasks in `ParallelRiskEvaluationService`. Because these live for `< 5ms`, Generational ZGC reclaims them in young-generation cycles with zero promotion to old-gen!
2. **`WriterBasedJsonGenerator`, `JsonWriteContext`, and `byte[]` (`[B`)**: Jackson 3 serializing `TransactionReceipt` into `RedisIdempotencyService`. Notice what is **absent**: zero reflection `Method`/`Field` objects, zero `HashMap$Node` churn from `InheritableThreadLocal` cloning, and zero ORM entity proxy allocations on the read-cached path!

### Exporting CPU, Off-CPU & Allocation Flame Graphs Locally

When running a live microservice (`./gradlew :services:ariel-ingestion-service:bootRun`), you can attach JFR or [`async-profiler`](https://github.com/async-profiler/async-profiler) with zero code edits or restarts:

```bash
# 1. Start a 30-second continuous JFR recording on a live Spring Boot 4 PID:
jcmd $(pgrep -f IngestionServiceApplication) JFR.start name=live duration=30s filename=live-ingestion.jfr settings=profile

# 2. Inspect summary & top hot methods via JDK 25's built-in CLI:
jfr summary live-ingestion.jfr
jfr view hot-methods live-ingestion.jfr
jfr view allocation-by-site live-ingestion.jfr

# 3. (Optional) Generate interactive HTML CPU & Allocation Flame Graphs with async-profiler:
asprof -d 30 -e cpu -f cpu-flamegraph.html $(pgrep -f IngestionServiceApplication)
asprof -d 30 -e alloc -f alloc-flamegraph.html $(pgrep -f IngestionServiceApplication)
```

> **How to Read a Flame Graph Like a Senior Performance Engineer**:
> - **Y-axis** is stack depth; **X-axis** is *percentage of samples* (alphabetical, NOT chronological time!).
> - Look for **wide flat plateaus at the top edge**: a wide plateau in `cpu` means that exact method is burning CPU cycles; a wide plateau in `alloc` means that method is churning TLAB heap buffers and driving GC frequency.

---

## Run the JFR Profiling Lab Yourself

```bash
bash .agents/skills/resilience-and-scaling-audit/scripts/run-perf-engineering-lab.sh
jfr summary tests/ariel-load-and-chaos-tests/build/jfr/ariel-fastpath-java25-profile.jfr
```

---

## Series Navigation

- **Previous in Series 4**: [<- Part 1 — Benchmarking Without Lying to Yourself: Coordinated Omission & HdrHistogram P99.99](./part-01-coordinated-omission-open-loop-and-microbenchmarks.md)
- **Next in Series 4**: [Part 3 — Sub-Millisecond Memory Physics: Generational ZGC Allocation Rates, Stall Headroom & Java 25 AppCDS ->](./part-03-generational-zgc-heap-headroom-and-appcds.md)
