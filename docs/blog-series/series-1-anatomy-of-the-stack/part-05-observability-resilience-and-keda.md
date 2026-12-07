---
title: "Wiring the Cloud-Native Nervous System: Resilience4j, OpenTelemetry, Prometheus, Grafana & KEDA"
published: false
description: "Tying SemaphoreBulkhead, CircuitBreaker, OTel Collector (:4318), Prometheus, Grafana, K8s HPA, and KEDA Kafka lag scaling into one loop."
tags: architecture, kubernetes, observability, devops
series: "Anatomy of a Modern Fintech Stack"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

A microservice stack without closed-loop backpressure and telemetry is just a cascading outage waiting for Black Friday. If downstream risk evaluation stalls at `200ms`, Virtual Threads will happily spawn 50,000 concurrent sockets until connection pools melt—and if your stream consumers scale on CPU instead of **Kafka consumer lag**, a backlog of 500,000 unprocessed payments can sit idle on 15%-CPU I/O-bound pods.

In the **Part 5 finale** of *Anatomy of a Modern Fintech Stack*, we wire **Resilience4j `2.3.0`**, **Micrometer**, **OpenTelemetry Collector**, **Prometheus**, **Grafana**, **Kubernetes HPA**, and **KEDA** into Project Ariel's self-protecting nervous system.

{% github linhtch90/ariel-system %}

### At-a-Glance: The Observability, Resilience & Scaling Matrix

| Layer | Artifact in Repo | Port / Endpoint | Closed-Loop Runtime Role |
| :--- | :--- | :--- | :--- |
| **Fault Tolerance** | [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) | In-JVM + RFC 9457 (`503`/`429`) | Micrometer-bound `CircuitBreaker` & `SemaphoreBulkhead` |
| **Centralized Logs** | [`ArielOpenTelemetryLogbackAppender.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielOpenTelemetryLogbackAppender.java) & [`loki-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/loki-config.yaml) | `:4318/v1/logs` $\rightarrow$ Loki `:3100/otlp` | `ScopedValue`/MDC + Virtual Thread OTLP logs $\rightarrow$ Loki 3.2 Structured Metadata |
| **OTel Collector** | [`deploy/observability/otel-collector-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/otel-collector-config.yaml) | `:4317` (gRPC), `:4318` (HTTP), `:8889` | Batches OTLP traces, metrics & logs from Spring Boot 4.1.2 |
| **Prometheus + Grafana** | [`prometheus.yml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/prometheus.yml) & [`grafana-datasources.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/grafana-datasources.yaml) | `:9090` & `:3000` | Scrapes `:8889` + `/actuator/prometheus` (`:8080`–`:8086`); queries PromQL & LogQL |
| **Fast-Path HPA** | [`deploy/k8s/ariel-deployments-and-hpa.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-deployments-and-hpa.yaml) | `/actuator/health/{liveness,readiness}` | Multi-AZ topology spread + `3 -> 100` replica CPU/RAM burst |
| **Lag-Driven KEDA** | [`ariel-keda-kafka-scaler.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-keda-kafka-scaler.yaml) & [`ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml) | Kafka `:9092` consumer groups | Scales stream (`3 -> 64`) & batch (`2 -> 32`) on partition lag |

![Project Ariel Scaling and Resilience Topology](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png)

---

## Why These Tools (And Not the Alternatives)

1. **In-Process Resilience4j (`SemaphoreBulkhead` + `CircuitBreaker`) over Istio/Envoy Service Mesh Only**: Sidecar proxies add extra localhost TCP hops to a `<15ms P99` budget and lack rich domain context. Keeping Resilience4j inside `libs/ariel-observability-starter` lets [`GlobalProblemDetailExceptionHandler.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java) translate `CallNotPermittedException` (`503 SERVICE_UNAVAILABLE`) and `BulkheadFullException` (`429 TOO_MANY_REQUESTS`) directly into RFC 9457 `ProblemDetail` payloads enriched with `correlationId` and `tenantId`.
2. **OpenTelemetry Collector (`:4318`) + Prometheus (`:9090`) over Proprietary APM Agents**: Spring Boot 4.1.2's first-party `spring-boot-starter-opentelemetry` + `micrometer-registry-prometheus` emits vendor-neutral OTLP spans and histograms without bytecode-rewriting `-javaagent` overhead.
3. **Hybrid HPA (API Tier) + KEDA (Async Tier) over CPU-Only Autoscaling**: Synchronous HTTP pods (`ariel-ingestion-service`) correlate directly with CPU/memory utilization, so Kubernetes `autoscaling/v2` HPA scales `3 -> 100` pods with zero stabilization delay (`stabilizationWindowSeconds: 0`). Asynchronous stream and batch workers spend most wall-clock time awaiting network I/O to ClickHouse, ScyllaDB, and PostgreSQL—making **KEDA Kafka Consumer Lag** the only truthful scaling signal.

---

## Deep Wiring 1: Type-Safe Resilience4j Bound to Micrometer & RFC 9457

Every servlet microservice automatically inherits [`ArielResilienceProperties.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielResilienceProperties.java) (a Java 25 compact-constructor `record` tunable via `ARIEL_RESILIENCE_*` env vars) and [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java), which binds `CircuitBreakerRegistry` and `BulkheadRegistry` straight to Micrometer's `MeterRegistry`:

```java
@ConfigurationProperties(prefix = "ariel.resilience")
public record ArielResilienceProperties(
        float failureRateThreshold,
        int slidingWindowSize,
        long waitDurationInOpenStateMs,
        long slowCallDurationThresholdMs,
        float slowCallRateThreshold,
        int bulkheadMaxConcurrentCalls,
        long bulkheadMaxWaitDurationMs
) {
    public ArielResilienceProperties {
        failureRateThreshold = failureRateThreshold <= 0 ? 50.0f : failureRateThreshold;
        slidingWindowSize = slidingWindowSize <= 0 ? 100 : slidingWindowSize;
        waitDurationInOpenStateMs = waitDurationInOpenStateMs <= 0 ? 10_000L : waitDurationInOpenStateMs;
        slowCallDurationThresholdMs = slowCallDurationThresholdMs <= 0 ? 200L : slowCallDurationThresholdMs;
        slowCallRateThreshold = slowCallRateThreshold <= 0 ? 80.0f : slowCallRateThreshold;
        bulkheadMaxConcurrentCalls = bulkheadMaxConcurrentCalls <= 0 ? 500 : bulkheadMaxConcurrentCalls;
        bulkheadMaxWaitDurationMs = bulkheadMaxWaitDurationMs < 0 ? 10L : bulkheadMaxWaitDurationMs;
    }
}
```

When `ariel-edge-gateway` routes traffic (`ingestionCircuitBreaker.executeSupplier(...)`), [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) binds every state transition (`CLOSED -> OPEN -> HALF_OPEN`) and bulkhead permit gauge directly to Prometheus, while [`GlobalProblemDetailExceptionHandler.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java) converts open-circuit or bulkhead rejections into clean RFC 9457 JSON responses:

```java
@Bean
@ConditionalOnMissingBean
public BulkheadRegistry arielBulkheadRegistry(
        ArielResilienceProperties props,
        ObjectProvider<MeterRegistry> meterRegistryProvider
) {
    BulkheadConfig config = BulkheadConfig.custom()
            .maxConcurrentCalls(props.bulkheadMaxConcurrentCalls())
            .maxWaitDuration(Duration.ofMillis(props.bulkheadMaxWaitDurationMs()))
            .build();

    BulkheadRegistry registry = BulkheadRegistry.of(config);
    MeterRegistry meterRegistry = meterRegistryProvider.getIfAvailable();
    if (meterRegistry != null) {
        TaggedBulkheadMetrics.ofBulkheadRegistry(registry).bindTo(meterRegistry);
    }
    return registry;
}
```

```java
@ExceptionHandler(CallNotPermittedException.class)
public ProblemDetail handleCircuitBreakerOpen(CallNotPermittedException ex) {
    ProblemDetail detail = ProblemDetail.forStatusAndDetail(
            HttpStatus.SERVICE_UNAVAILABLE,
            "Downstream service circuit breaker is OPEN: " + ex.getCausingCircuitBreakerName()
    );
    detail.setTitle("CIRCUIT_BREAKER_OPEN");
    detail.setType(URI.create("https://ariel.io/errors/circuit-breaker-open"));
    enrichWithContext(detail);
    return detail;
}
```

---

## Deep Wiring 2: The 3-Signal Telemetry Pipeline (Actuator + OTel `:4318` -> Loki & Prometheus -> Grafana)

Here is how metrics, distributed traces, and `ScopedValue`-enriched centralized logs flow across [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml) and `deploy/observability/`:

```text
7 Ariel Services (:8080–:8086)
  ├── OTLP Logs (:4318/v1/logs via ArielOpenTelemetryLogbackAppender) ──► otel-collector ──► Grafana Loki 3.2 (:3100/otlp)
  ├── OTLP Metrics/Traces (:4318 HTTP / :4317 gRPC)                   ──► otel-collector ──► :8889 Exporter
  └── /actuator/prometheus Pull                                       ─────────────────────┐         │
                                                                                           ▼         ▼
                                                            Grafana (:3000 PromQL & LogQL) ◄── Prometheus (:9090, 5s scrape)
```

Even inside forked `StructuredTaskScope` child Virtual Threads (where `ThreadLocal` `MDC` does not automatically copy), [`ArielOpenTelemetryLogbackAppender.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielOpenTelemetryLogbackAppender.java) overlays `RequestContextHolder.CONTEXT` (`ScopedValue`) onto every OpenTelemetry `LogRecordBuilder`—indexing `service.name` in Loki while storing `correlationId`, `tenantId`, `idempotencyKey`, and `errorCode` as Loki 3 Structured Metadata (`{service_name=~"ariel-.*"} | correlationId="..."`).

In [`deploy/observability/otel-collector-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/otel-collector-config.yaml), the OpenTelemetry Collector receives OTLP gRPC (`:4317`) and HTTP (`:4318`), batches payloads (`timeout: 1s`, `send_batch_size: 1024`), routes logs to `http://loki:3100/otlp`, and exposes aggregated metrics on `:8889`, while [`deploy/observability/prometheus.yml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/prometheus.yml) scrapes both `:8889` and all 7 microservice `/actuator/prometheus` endpoints every `5s`:

```yaml
global:
  scrape_interval: 5s
  evaluation_interval: 5s

scrape_configs:
  - job_name: 'otel-collector'
    static_configs:
      - targets: ['otel-collector:8889']

  - job_name: 'ariel-microservices'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets:
          - 'host.docker.internal:8080'
          - 'host.docker.internal:8081'
          - 'host.docker.internal:8082'
          - 'host.docker.internal:8083'
          - 'host.docker.internal:8084'
          - 'host.docker.internal:8085'
          - 'host.docker.internal:8086'
```

---

## Deep Wiring 3: Zero-Downtime Multi-AZ HPA, CronJobs & KEDA Lag Autoscaling

In production Kubernetes (`ariel-prod` namespace), three manifests coordinate elastic capacity without dropping a single in-flight transaction:
- **Synchronous Fast Path ([`ariel-deployments-and-hpa.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-deployments-and-hpa.yaml))**: Enforces Multi-AZ `topologySpreadConstraints` (`maxSkew: 1` across `topology.kubernetes.io/zone`), pairs `preStop: ["sh", "-c", "sleep 5"]` with Spring Boot's `server.shutdown=graceful` so kube-proxy/Ingress drains endpoints before Tomcat stops accepting connections, boots in `<2s` via `-XX:SharedArchiveFile=application.jsa`, and doubles replicas every `15s` (`3 -> 100`) on 70% CPU:

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: ariel-ingestion-service-hpa
  namespace: ariel-prod
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: ariel-ingestion-service
  minReplicas: 3
  maxReplicas: 100
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      policies:
        - type: Percent
          value: 100
          periodSeconds: 15
    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
        - type: Percent
          value: 10
          periodSeconds: 60
```
- **Streaming Consumer Scaling ([`ariel-keda-kafka-scaler.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-keda-kafka-scaler.yaml))**: Watches `ariel.transactions.validated` lag for `ariel-stream-processor-group` every `10s`, scaling `3 -> 64` pods whenever lag exceeds `5000`:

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

- **Scheduled EOD Cutoff + Partition Worker Scaling ([`ariel-batch-cronjob-and-keda.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/k8s/ariel-batch-cronjob-and-keda.yaml))**: Fires `ariel-eod-settlement-reconciliation` at `15 0 * * *` (`00:15 UTC`, `concurrencyPolicy: Forbid`) against `ariel-postgres-read-replica` (`?reWriteBatchedInserts=true`) while KEDA scales `ariel-batch-processor` (`2 -> 32` pods) on `ariel.batch.partitions` (`lagThreshold: "4"`).

> **Production War Story: Never Use `ThreadPoolBulkhead` with Java 25 Virtual Threads (Plus One OTLP Test Trap)**
> 1. **`SemaphoreBulkhead` vs `ThreadPoolBulkhead`**: Resilience4j offers two bulkhead types. Using `ThreadPoolBulkhead` on Java 25 forces Virtual Thread requests onto a fixed platform thread pool—destroying `ScopedValue` bindings and re-introducing thread-pool starvation! `BulkheadRegistry` (`SemaphoreBulkhead`, defaulting to `500` permits and `10ms` max wait in `ArielResilienceProperties`) bounds concurrency on the calling Virtual Thread with near-zero memory overhead and keeps `ScopedValue` context intact.
> 2. **Silence OTLP Export in Offline Tests**: With `spring-boot-starter-opentelemetry` on every service's classpath, `@SpringBootTest` attempts background HTTP exports to `localhost:4318`, cluttering logs or adding shutdown lag when the OTel Collector isn't running. Passing `"management.otlp.metrics.export.enabled=false"` in test properties keeps CI runs deterministic and silent.

---

## Verify & Run It Yourself

Run the full load, backpressure, and chaos resilience suite locally, then spin up the live OpenTelemetry + Prometheus + Grafana stack:

```bash
# 1. Run 10k-request Virtual Thread benchmark, noisy-neighbor 429 test & Resilience4j chaos suite
./gradlew :libs:ariel-observability-starter:test :tests:ariel-load-and-chaos-tests:test

# 2. Boot OTel Collector (:4318), Prometheus (:9090) & Grafana (:3000, login admin / ariel)
docker compose up -d otel-collector prometheus grafana
curl -s http://localhost:8080/actuator/prometheus | grep -E "resilience4j_(circuitbreaker|bulkhead)"
```

---

## Series Navigation & Companion Reading

- **Previous in Series 1**: [<- Part 4 — ClickHouse and ScyllaDB Together: Pairing Columnar OLAP with Wide-Column Telemetry Behind Kafka](./part-04-analytical-power-duo-clickhouse-and-scylladb.md)
- **Restart Series 1**: [Part 1 — The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 & AppCDS Docker](./part-01-build-and-runtime-backbone.md)
- **Series 2 Companion (Kubernetes & Day-2 Ops)**: [Day-2 Kubernetes Engineering: Fast-Boot Containers, Multi-AZ Probes, Zero-Downtime Flyway & HPA vs. KEDA](../series-2-cloud-native-blueprint/part-06-day2-kubernetes-appcds-and-autoscaling.md)
- **Series 3 Companion (Chaos & Benchmarks)**: [Surviving a 100x Flash Sale & Total Redis Blackout: Chaos Engineering with Java 25 & Resilience4j](../series-3-java25-and-springboot4/part-05-chaos-engineering-flash-sales-and-resilience4j.md)
