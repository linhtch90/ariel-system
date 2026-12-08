---
title: "Sub-Millisecond Memory Physics: Generational ZGC Allocation Rates, Stall Headroom & Java 25 AppCDS"
published: false
description: "Master Generational ZGC on Java 25: colored pointers, allocation stall math, container MaxRAMPercentage sizing, and <2s AppCDS cold starts."
tags: performance, java, docker, cloudnative
series: "Performance Engineering & JVM Profiling Lab"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

In [Part 2](./part-02-java25-jfr-profiling-pinning-and-flamegraphs.md), our JFR allocation profile showed that every concurrent payment transaction allocates ephemeral `StackChunk` continuations, immutable Java 25 `record` DTOs, and Jackson 3 `byte[]` buffers.

At **`23,500 RPS`**, even a lean **`12 KB` of transient allocations per payment** generates **`~282 MB/sec` of young-object churn** on a single JVM!

On legacy ParallelGC or poorly tuned G1GC heaps, `282 MB/sec` triggers periodic `15ms–80ms` Stop-The-World (STW) young evacuation pauses—blowing right past Project Ariel's entire **`<15ms P99` latency budget** in a single GC hiccup.

In **Part 3**, we dissect the memory and startup physics keeping [**Project Ariel**](https://github.com/linhtch90/ariel-system) under **`0.5ms` GC pauses** and **`<2s` Kubernetes cold starts**: **Java 25 Generational ZGC**, **Allocation-Stall Headroom Math**, and **Layered AppCDS Containerization**.

{% github linhtch90/ariel-system %}

---

## 1. How Generational ZGC Achieves `<0.5ms` Pauses Regardless of Heap Size

In Java 25 (`OpenJDK 25.0.3+`), enabling [`-XX:+UseZGC`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.java25-conventions.gradle) activates **Generational ZGC** automatically *(reminder: `-XX:+ZGenerational` was removed in JDK 24/25 after becoming the sole ZGC implementation)*.

Why don't ZGC pause times grow with heap size or live-set size like G1GC?

1. **Concurrent Compaction via Colored Pointers & Load Barriers**:
   - Classic collectors stop all application threads to move surviving objects and rewrite every pointer on the stack and heap.
   - ZGC moves objects **concurrently while Virtual Threads continue serving HTTP traffic**! If a Virtual Thread dereferences an un-remapped pointer to an object that just moved, a tiny JIT-inlined **Load Barrier** intercepts the read in nanoseconds, looks up the forwarding table, heals the pointer in-place ("self-healing"), and continues without pausing the JVM.
2. **Why Generational Mode Changed Everything for Microservices**:
   - Non-generational ZGC (JDK 15–20) had to scan the *entire* heap (including long-lived Spring singleton beans and Caffeine L1 cache entries!) on every cycle.
   - **Generational ZGC** separates young regions (`StackChunk`s, `TransactionCommand` records, Jackson buffers that die within `13ms`) from old regions (`Caffeine` L1 cache + Spring context). Young collections scan **only ephemeral regions**, slashing ZGC CPU overhead by **4x** and cutting required heap headroom dramatically!

---

## 2. The Only Way ZGC Pauses Hard: `jdk.ZAllocationStall` & Headroom Math

If Generational ZGC compacts concurrently, does that mean GC can *never* spike your `P99.9` latency?

**Wrong!** Every concurrent collector obeys one unforgiving conservation law:

$$\text{Application Allocation Rate } (\text{MB/s}) < \text{Concurrent ZGC Reclamation Rate } (\text{MB/s})$$

If a flash sale drives your allocation rate to `800 MB/s` while your container only has `64 MB` of free heap headroom (and `1000m` throttled Kubernetes CPU limits starving ZGC background threads!), the mutator Virtual Threads hit `0 bytes free` before the concurrent young cycle finishes. At that exact microsecond, ZGC emits a **`jdk.ZAllocationStall`** event (which we gate at **`== 0`** in [`Java25JfrAndZgcProfilingLabTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/Java25JfrAndZgcProfilingLabTest.java)!) and **blocks the allocating thread until memory frees up**!

### Sizing Container Memory & CPU for Generational ZGC

Look at [`deploy/docker/Dockerfile.java25-cds`](https://github.com/linhtch90/ariel-system/blob/main/deploy/docker/Dockerfile.java25-cds) and [`deploy/k8s/ariel-deployments-and-hpa.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-deployments-and-hpa.yaml):

```yaml
env:
  - name: JAVA_TOOL_OPTIONS
    value: "--enable-preview -XX:+UseZGC -XX:MaxRAMPercentage=75.0 -XX:SharedArchiveFile=application.jsa"
resources:
  requests:
    cpu: "500m"
    memory: "512Mi"
  limits:
    cpu: "2000m"
    memory: "1Gi"
```

Three production sizing rules protect every pod here:
1. **`-XX:MaxRAMPercentage=75.0` (`768 MiB` max heap inside a `1 GiB` cgroup)**: Leaves `256 MiB` (`25%`) for non-heap memory—Metaspace, AppCDS mapped archive pages, Direct Netty/NIO socket buffers, ZGC forwarding tables, and carrier-thread native stacks—preventing the Linux OOMKiller (`Exit Code 137`).
2. **Heap Headroom Above Live Set (`>= 2.5x` Live Set)**: If Spring Boot + a `100,000`-entry L1 Caffeine cache occupy `~220 MiB` of Old-Gen live set, a `768 MiB` heap gives Generational ZGC **`~548 MiB` of Young-Gen runway**—nearly **2 full seconds** of `282 MB/s` allocation burst capacity while a young collection finishes in `<15ms`!
3. **Never Starve ZGC of vCPUs (`limits.cpu >= 2000m`)**: Concurrent GC threads run *alongside* carrier threads. Capping a high-RPS ZGC container at `limits.cpu: 500m` causes Linux CFS quota throttling (`container_cpu_cfs_throttled_seconds_total`), freezing ZGC worker threads mid-cycle and inducing allocation stalls!

### Inspecting Live ZGC Telemetry With `-Xlog:gc*`

When tuning heap headroom under `k6` load, add unified GC logging to verify zero stalls and `<0.5ms` safepoint pauses:

```bash
JAVA_TOOL_OPTIONS="--enable-preview -XX:+UseZGC -Xlog:gc,gc+phases,gc+mmu:file=build/zgc.log:time,uptime,level,tags" \
  ./gradlew :services:ariel-ingestion-service:bootRun
```

In `build/zgc.log`, verify two lines:
- `Pause Mark Start` / `Pause Relocate Start`: consistently **`0.020ms – 0.150ms`**.
- Zero occurrences of `Allocation Stall`.

---

## 3. Eliminating the Cold-Start Penalty With Java 25 AppCDS (`<2s` Boot)

Remember our JFR forensic discovery in Part 2? When a cold JVM boots without pre-loaded classes, two bad things happen simultaneously during a Kubernetes HPA burst (`3 -> 100` pods):
1. Parsing, verifying, and linking ~14,000 Spring Boot + Jackson + Kafka JAR classes burns **`6–12 seconds` of high CPU** before `/actuator/health/readiness` turns `UP`.
2. Early concurrent Virtual Threads contend on `BuiltinClassLoader.loadClassOrNull` locks.

In [`deploy/docker/Dockerfile.java25-cds`](https://github.com/linhtch90/ariel-system/blob/main/deploy/docker/Dockerfile.java25-cds), we solve both at container **build time** using Spring Boot Layered Extraction + **Java 25 Application Class-Data Sharing (AppCDS)**:

```dockerfile
# 1. Extract Spring Boot layered JAR (dependencies vs application bytecode)
RUN java -Djarmode=tools -jar app.jar extract --layers --launcher --destination extracted

# 2. Training Run at Docker Build Time: load & pre-verify all classes into application.jsa!
RUN java --enable-preview \
    -XX:ArchiveClassesAtExit=application.jsa \
    -Dspring.context.exit=onRefresh \
    -Dspring.main.web-application-type=none \
    -Dspring.flyway.enabled=false \
    -Dspring.batch.job.enabled=false \
    -Dmanagement.otlp.metrics.export.enabled=false \
    org.springframework.boot.loader.launch.JarLauncher || true

# 3. Production Runtime: mmap() pre-parsed class metadata in <2 seconds with full HotSpot C2 + ZGC!
ENV JAVA_TOOL_OPTIONS="--enable-preview -XX:+UseZGC -XX:MaxRAMPercentage=75.0 -XX:SharedArchiveFile=application.jsa"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
```

Why AppCDS over GraalVM Native Image for a `23,500 RPS` fintech engine?
- **GraalVM Native Image** boots in `~150ms`, *but* uses SerialGC (or Enterprise G1) with lower peak JIT throughput than HotSpot C2 + Generational ZGC under sustained multi-core allocation load.
- **Java 25 AppCDS** maps `application.jsa` directly into read-only shared OS pages via `mmap()`, slashing cold startup to **`< 2 seconds`** while preserving **100% of HotSpot C2 profile-guided inlining, JFR profiling, and sub-millisecond Generational ZGC**!

---

## Series Navigation

- **Previous in Series 4**: [<- Part 2 — Java 25 JFR Profiling & Flame Graphs: Catching Virtual Thread Pinning & Heap Hotspots](./part-02-java25-jfr-profiling-pinning-and-flamegraphs.md)
- **Next in Series 4**: [Part 4 — Database & Wire I/O Performance Physics: SQL EXPLAIN Plans, 10.5x Batching & Keyset vs. OFFSET ->](./part-04-database-wire-physics-explain-and-batching.md)
