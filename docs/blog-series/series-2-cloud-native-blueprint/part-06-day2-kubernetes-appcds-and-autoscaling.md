---
title: "Day-2 Kubernetes Engineering: Fast-Boot Containers, Multi-AZ Probes, Zero-Downtime Flyway & HPA vs. KEDA"
published: false
description: "Day-2 Kubernetes patterns for 99.99% uptime: AppCDS <2s cold starts, Multi-AZ spread, graceful draining, Flyway, and HPA vs KEDA."
tags: kubernetes, cloudnative, microservices, devops
series: "Beyond CRUD Microservices: Cloud-Native Blueprint"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

Day-1 Kubernetes is seductively simple: write a 25-line `Deployment` YAML, run `kubectl apply`, and watch three green pods come up in staging.

**Day-2 Kubernetes**—where real `99.99%` SLAs (`<52 minutes` of downtime *per year*) are won or lost—is an entirely different sport. What happens when a flash sale multiplies traffic 10x in 45 seconds and freshly scheduled JVM pods take 18 seconds to warm up? What happens when a rolling update sends `SIGTERM` to pods that kube-proxy is *still* routing live checkouts to? Or when 500,000 events pile up in Apache Kafka while CPU-based autoscalers sit idle at 3 replicas?

In this Season Finale of **Beyond CRUD Microservices**, we open up the production container, topology, migration, and autoscaling manifests of [**Project Ariel**](https://github.com/linhtch90/ariel-system) (`deploy/docker/`, `deploy/k8s/`, `deploy/observability/`, and `tests/k6/`).

{% github linhtch90/ariel-system %}

---

## 1. `<2s` Cold Starts: Layered Jars, Java 25 AppCDS & `UID 10001`

Horizontal autoscaling is only as fast as your container's cold-start time. If HPA scales `ariel-ingestion-service` from `3 -> 60` pods during a traffic spike, slow classpath scanning turns new pods into CPU sponges right when the cluster is under maximum stress.

In [`deploy/docker/Dockerfile.java25-cds`](https://github.com/linhtch90/ariel-system/blob/main/deploy/docker/Dockerfile.java25-cds), we combine **Spring Boot 4.1.2 layered extraction**, **Application Class-Data Sharing (AppCDS)**, **Generational ZGC**, and an unprivileged **`ariel:10001`** user:

```dockerfile
FROM eclipse-temurin:25-jre-noble AS builder
WORKDIR /extract
ARG JAR_FILE
COPY ${JAR_FILE} application.jar
RUN java -Djarmode=tools -jar application.jar extract --layers --launcher --destination extracted

FROM eclipse-temurin:25-jre-noble AS runtime
WORKDIR /app
RUN groupadd -r ariel && useradd -r -g ariel -u 10001 ariel

COPY --from=builder /extract/extracted/dependencies/ ./
COPY --from=builder /extract/extracted/spring-boot-loader/ ./
COPY --from=builder /extract/extracted/snapshot-dependencies/ ./
COPY --from=builder /extract/extracted/application/ ./

# Pre-bake AppCDS shared class archive during image build for <2s cold pod boot
RUN java --enable-preview \
    -XX:ArchiveClassesAtExit=application.jsa \
    -Dspring.context.exit=onRefresh \
    -Dspring.main.web-application-type=none \
    -Dspring.flyway.enabled=false \
    -Dspring.batch.job.enabled=false \
    -Dmanagement.otlp.metrics.export.enabled=false \
    org.springframework.boot.loader.launch.JarLauncher || true

RUN chown -R ariel:ariel /app
USER ariel
ENV JAVA_TOOL_OPTIONS="--enable-preview -XX:+UseZGC -XX:MaxRAMPercentage=75.0 -XX:SharedArchiveFile=application.jsa"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
```

Three production details do heavy lifting here:
1. **Cache-Optimal OCI Layers**: Third-party `dependencies/` change rarely, while your `application/` layer is kilobytes—slashing CI registry pushes and node image pulls.
2. **Offline AppCDS Training Run**: Booting `JarLauncher` with `-Dspring.context.exit=onRefresh` and `-XX:ArchiveClassesAtExit=application.jsa` pre-parses thousands of Spring/Jackson classes into a memory-mapped archive without needing a database at `docker build` time.
3. **Container-Aware ZGC Sizing**: `-XX:MaxRAMPercentage=75.0` leaves `25%` headroom for JVM metaspace, off-heap DirectByteBuffers, Virtual Thread stacks, and OS socket buffers inside a `1Gi` pod limit—preventing surprise Linux `OOMKilled` (`Exit Code 137`) evictions.

---

## 2. Multi-AZ Spread, Probe Triads & Zero-Drop Draining

Surviving an entire Availability Zone failure *and* deploying 20 times a day with zero dropped `POST /api/v1/transactions` calls requires tight coordination between Kubernetes and Spring Boot (`server.shutdown: graceful` + `management.endpoint.health.probes.enabled: true`).

In [`deploy/k8s/ariel-deployments-and-hpa.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-deployments-and-hpa.yaml), every stateless API deployment enforces strict zone anti-skew, `maxUnavailable: 0`, all three health probes, and a `preStop` propagation buffer:

```yaml
spec:
  replicas: 3
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 25%
      maxUnavailable: 0
  template:
    spec:
      terminationGracePeriodSeconds: 45
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: topology.kubernetes.io/zone
          whenUnsatisfiable: DoNotSchedule
          labelSelector:
            matchLabels:
              app.kubernetes.io/name: ariel-ingestion-service
      containers:
        - name: ariel-ingestion-service
          startupProbe:
            httpGet: { path: /actuator/health/liveness, port: 8081 }
            failureThreshold: 15
            periodSeconds: 2
          readinessProbe:
            httpGet: { path: /actuator/health/readiness, port: 8081 }
            periodSeconds: 5
            failureThreshold: 2
          livenessProbe:
            httpGet: { path: /actuator/health/liveness, port: 8081 }
            periodSeconds: 10
            failureThreshold: 3
          lifecycle:
            preStop:
              exec:
                command: ["sh", "-c", "sleep 5"]
```

Why does that `45s` shutdown sequence need `preStop: sleep 5` *before* `server.shutdown: graceful` (`30s`)? Because Kubernetes removes a terminating pod from `EndpointSlices` **concurrently** with firing container lifecycle hooks:

```text
Pod Termination Triggered (RollingUpdate / HPA Scale-Down)
 ├── t = 0s..5s  : [K8s Control Plane] EndpointSlice removal propagates to Ingress & kube-proxy
 │                 [Container]         preStop runs `sleep 5` -> Tomcat STILL accepts stray in-flight packets!
 ├── t = 5s      : [Kubelet]           Sends SIGTERM to JVM
 ├── t = 5s..35s : [Spring Boot 4.1]   `server.shutdown: graceful` rejects new sockets, drains active Virtual Threads (max 30s)
 └── t = 45s     : [Kubelet]           `terminationGracePeriodSeconds: 45` safety ceiling (SIGKILL never reached)
```

During that rolling update, `v1` and `v2` pods run **simultaneously** against PostgreSQL 17. That is why Project Ariel enforces **Expand-and-Contract Flyway Migrations** (`spring.jpa.hibernate.ddl-auto: validate`): never rename or drop a column in a single release. Release 1 *expands* (`ALTER TABLE ledger_entries ADD COLUMN IF NOT EXISTS settlement_ref VARCHAR(64)`), Release 2 migrates readers/writers, and Release 3 *contracts*.

---

## 3. Right-Sizing Autoscalers: HPA vs. KEDA vs. `CronJob`

One autoscaler cannot govern synchronous HTTP APIs, asynchronous Kafka consumers, and cutoff settlement jobs:

| Workload Plane | Bottleneck Signal | Autoscaler Manifest | Bounds & Stabilization |
| :--- | :--- | :--- | :--- |
| **Stateless Fast-Path APIs** (`Edge`, `Ingestion`, `Risk`) | CPU (`70%`), Memory (`80%`) & RPS | Kubernetes **`HorizontalPodAutoscaler` (`autoscaling/v2`)** | **`3 -> 100` pods** (`+100%/15s` up, `300s` down window) |
| **Streaming Consumers** (`ariel-stream-processor`) | Kafka Consumer Group Lag (`> 5,000` msgs) | **KEDA `ScaledObject`** ([`ariel-keda-kafka-scaler.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-keda-kafka-scaler.yaml)) | **`3 -> 64` pods** (`10s` poll, `180s` cooldown) |
| **Cutoff Batch & Workers** (`ariel-batch-processor`) | `00:15 UTC` Schedule + Partition Queue Lag (`> 4`) | K8s **`CronJob`** + **KEDA `ScaledObject`** ([`ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml)) | **`2 -> 32` pods** (`concurrencyPolicy: Forbid`) |

> **Production War Story: Why CPU-Based HPA Was Completely Blind to a 500,000-Event Kafka Backlog**
> When we first load-tested a flash-sale burst, `ariel-ingestion-service` scaled out cleanly via CPU HPA, committing tens of thousands of transactions into PostgreSQL and Kafka. Meanwhile, `ariel-stream-processor` stayed pinned at **3 pods** while Kafka consumer lag climbed past `500,000` events! Why? Because Virtual Threads waiting on parallel network round-trips to ClickHouse (`:8123`) and ScyllaDB (`:9042`) unmount from carrier threads—consuming only **`~22%` CPU** even when every consumer thread is 100% saturated on I/O! Switching stream and batch workers to **KEDA (`keda.sh/v1alpha1`)** watching `ariel.transactions.validated` lag (`lagThreshold: "5000"`) made worker pods scale from `3 -> 64` within seconds of any backlog growth.

Here is the exact KEDA `ScaledObject` driving our stream-processor fleet alongside our OpenTelemetry (`:4318`) and Prometheus (`:9090`) pipeline:

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: ariel-stream-processor-kafka-scaler
  namespace: ariel-prod
spec:
  scaleTargetRef:
    name: ariel-stream-processor
  pollingInterval: 10
  cooldownPeriod: 180
  minReplicaCount: 3
  maxReplicaCount: 64
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: ariel-kafka.ariel-prod.svc.cluster.local:9092
        consumerGroup: ariel-stream-processor-group
        topic: ariel.transactions.validated
        lagThreshold: "5000"
        offsetResetPolicy: latest
```

And at `00:15 UTC` every night, `ariel-eod-settlement-reconciliation` ([`ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml)) triggers `dailySettlementReconciliationJob` across `8` partitions while `ariel-batch-processor` reads strictly from `POSTGRES_READ_REPLICA_URL` (`reWriteBatchedInserts=true`)—isolating heavy End-of-Day accounting from live checkouts:

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: ariel-eod-settlement-reconciliation
  namespace: ariel-prod
spec:
  schedule: "15 0 * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 2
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

Meanwhile, every pod exports Micrometer metrics (`/actuator/prometheus`) and OpenTelemetry traces/metrics via [`deploy/observability/otel-collector-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/otel-collector-config.yaml) (`:4317` gRPC / `:4318` HTTP $\rightarrow$ `:8889` Prometheus exporter) into Prometheus ([`prometheus.yml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/prometheus.yml), `5s` scrape interval) and Grafana.

![Project Ariel Polyglot & Observability Architecture](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png)

---

## 4. Proving Elasticity Under Fire with Grafana k6

Never trust autoscaling YAML you haven't spike-tested. [`tests/k6/ariel-scale-and-chaos.js`](https://github.com/linhtch90/ariel-system/blob/main/tests/k6/ariel-scale-and-chaos.js) drives a 4-stage traffic curve (`0 -> 100 -> 1,000 -> 1,000 -> 0 VUs`) with strict SLO gates (`p(95)<10`, `p(99)<15`, `rate<0.01`) *and* injects a `10%` client retry rate to verify cluster-wide idempotent replays under scale-out:

```javascript
export const options = {
  stages: [
    { duration: '30s', target: 100 },  // 1. Warmup baseline (<15ms P99 at minReplicas: 3)
    { duration: '1m',  target: 1000 }, // 2. 10x Spike (triggers HPA +100%/15s & KEDA lag scale-out)
    { duration: '2m',  target: 1000 }, // 3. Sustained peak load across ZGC, L1/L2 Cache & Outbox
    { duration: '30s', target: 0 },    // 4. Cool-off (verifies 300s HPA / 180s KEDA anti-thrash windows)
  ],
  thresholds: {
    http_req_duration: ['p(95)<10', 'p(99)<15'],
    http_req_failed: ['rate<0.01'],
  },
};
```

---

## 5. Run It Locally

Build an AppCDS-accelerated Java 25 image, apply the Kubernetes manifests, and fire the Grafana k6 spike test:

```bash
git clone https://github.com/linhtch90/ariel-system.git
cd ariel-system

# 1. Build a Spring Boot 4.1.2 JAR & package the non-root Java 25 AppCDS Docker image
./gradlew :services:ariel-ingestion-service:bootJar
docker build -f deploy/docker/Dockerfile.java25-cds \
  --build-arg JAR_FILE=services/ariel-ingestion-service/build/libs/ariel-ingestion-service-1.0.0-SNAPSHOT.jar \
  -t ghcr.io/linhtch90/ariel-ingestion-service:1.0.0 .

# 2. Apply Multi-AZ Deployments, HPA, CronJob & KEDA Scalers (or boot local Compose stack)
kubectl apply -f deploy/k8s/ariel-deployments-and-hpa.yaml
kubectl apply -f deploy/k8s/ariel-keda-kafka-scaler.yaml
kubectl apply -f deploy/k8s/ariel-batch-cronjob-and-keda.yaml

# 3. Execute the 4-stage Grafana k6 Autoscaling & Idempotent Replay Suite
k6 run tests/k6/ariel-scale-and-chaos.js
```

---

## Series Navigation & Companion Reading

That wraps up all 6 parts of **Beyond CRUD Microservices: Cloud-Native Blueprint**! Explore the full 17-part trilogy below:

- **Series Roadmap**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **Previous in Series 2**: [Part 5 — How Elite Teams Test Microservices: Running 7 Services, Load & Chaos Suites Locally with Zero Docker](./part-05-five-layer-zero-docker-testing-pyramid.md) • [Restart Series 2 at Part 1](./part-01-bounded-contexts-and-monorepo-governance.md)
- **Companion Deep-Dives**:
  - [Series 1, Part 5 — Wiring the Cloud-Native Nervous System: Resilience4j, Micrometer, OpenTelemetry, Prometheus, Grafana & KEDA](../series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md)
  - [Series 3, Part 5 — Surviving a 100x Flash Sale & Total Redis Blackout: Chaos Engineering with Java 25 & Resilience4j](../series-3-java25-and-springboot4/part-05-chaos-engineering-flash-sales-and-resilience4j.md)
