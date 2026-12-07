---
title: "Monitoring Microservices from Scratch: Actuator, OpenTelemetry, Prometheus & Grafana Setup"
published: false
description: "Step-by-step beginner guide to setting up Spring Boot Actuator, Micrometer, OpenTelemetry Collector, Prometheus, and Grafana for microservices."
tags: beginners, springboot, monitoring, devops
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

When you build your first single-server Spring Boot app, "monitoring" usually means watching `System.out.println` scroll past in your IDE terminal.

The day you launch **7 microservices** (like `:8080` through `:8086` in [**Project Ariel**](https://github.com/linhtch90/ariel-system)), watching terminal logs stops working immediately:
- *"Which of the 7 services is causing checkout latency to spike from `12ms` to `400ms`?"*
- *"Is `ariel-ledger-service` running out of PostgreSQL connections or memory?"*
- *"Did a Resilience4j Circuit Breaker just trip OPEN?"*

In **Part 7**, we will demystify every monitoring tool in a modern Spring Boot stack—**Spring Boot Actuator, Micrometer, OpenTelemetry Collector, Prometheus, and Grafana**—and walk line-by-line through how they are configured and integrated inside Project Ariel so you can run the entire dashboard stack on your laptop in 60 seconds.

{% github linhtch90/ariel-system %}

---

## 1. Who Does What? (The Monitoring Stack in Plain English)

Beginners often get confused because five tool names always appear together. Here is the simplest way to picture each tool's exact job:

```text
 ┌──────────────────────────────────────────────────────────────────────┐
 │ Your 7 Spring Boot Microservices (:8080 .. :8086)                    │
 │  • Actuator   = Exposes /actuator/health & /actuator/prometheus URLs │
 │  • Micrometer = The "speedometer" inside Java counting RPS & timers  │
 │  • Spring OTel= Ships traces & OTLP telemetry out to port :4318      │
 └───────────────┬───────────────────────────────────┬──────────────────┘
                 │ Push OTLP (:4318)                 │ Pull / Scrape every 5s
                 ▼                                   │ (/actuator/prometheus)
     ┌────────────────────────┐                      │
     │ OpenTelemetry Collector│ (:8889)              │
     │ Receives & batches OTLP├──────────┐           │
     └────────────────────────┘          ▼           ▼
                                 ┌───────────────────────────┐
                                 │ Prometheus (:9090)        │
                                 │ Time-series metrics DB    │
                                 └─────────────┬─────────────┘
                                               │ Queries PromQL
                                               ▼
                                 ┌───────────────────────────┐
                                 │ Grafana (:3000)           │
                                 │ Visual web charts & alerts│
                                 └───────────────────────────┘
```

- **Micrometer**: Think of it like SLF4J, but for **metrics** (counters, timers, gauges). Your Java code records metrics once; Micrometer formats them for any monitoring backend.
- **Spring Boot Actuator**: Adds built-in operational HTTP endpoints to your service (`/actuator/health` for Kubernetes health checks and `/actuator/prometheus` for metric scraping).
- **OpenTelemetry (OTel) Collector**: A vendor-neutral proxy router (`:4317`/`:4318`) that receives traces and metrics pushed by your apps, batches them efficiently, and exports them cleanly.
- **Prometheus**: A database built specifically for numbers over time (*"What was our 99th-percentile latency every 5 seconds for the last 24 hours?"*).
- **Grafana**: The browser dashboard (`http://localhost:3000`) that turns Prometheus data into live charts and incident alerts.

---

## 2. Step 1: Integrating Every Spring Boot Microservice

How do we avoid copy-pasting monitoring dependencies across 7 microservices?

### A. Shared Build Convention (`ariel.spring-boot-service.gradle`)
In [`buildSrc/src/main/groovy/ariel.spring-boot-service.gradle`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.spring-boot-service.gradle), **every microservice** automatically inherits three dependencies:

```groovy
dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-webmvc'
    implementation 'org.springframework.boot:spring-boot-starter-actuator'       // Health & operational endpoints
    implementation 'org.springframework.boot:spring-boot-starter-opentelemetry'  // OpenTelemetry OTLP metrics/traces
    implementation 'io.micrometer:micrometer-registry-prometheus'                // Formats /actuator/prometheus
}
```

### B. Exposing Health Probes & Prometheus Endpoints in `application.yml`
In each service's [`application.yml`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/resources/application.yml), ten lines turn on Prometheus scraping and Kubernetes readiness/liveness probes:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,prometheus,metrics
  endpoint:
    health:
      probes:
        enabled: true
      show-details: always
```

> **Beginner Tip — Liveness vs. Readiness Probes**:
> Enabling `probes.enabled: true` gives Kubernetes two vital URLs:
> - `/actuator/health/liveness`: *"Is the JVM frozen/deadlocked? If yes, restart the container."*
> - `/actuator/health/readiness`: *"Is this pod ready to accept user traffic right now? If not, stop routing traffic here until it finishes booting or draining."*

### C. Auto-Binding Custom Business & Resilience Metrics
Out of the box, Spring Boot and Micrometer already track **HTTP RPS, P95/P99 latency, JVM memory, ZGC pause times, and HikariCP database pool usage**.

To also track our **Circuit Breakers** and **Bulkheads** automatically, [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) binds Resilience4j directly into Spring's `MeterRegistry`:

```java
MeterRegistry meterRegistry = meterRegistryProvider.getIfAvailable();
if (meterRegistry != null) {
    TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry);
    TaggedBulkheadMetrics.ofBulkheadRegistry(registry).bindTo(meterRegistry);
}
```

And remember `ScopedValueCorrelationFilter` from Part 4? Every single request and error response carries `X-Correlation-Id`, so when Grafana shows an error spike at `14:02 UTC`, you can grab one `correlationId` and trace that exact request across every service!

---

## 3. Step 2: Setting Up OTel Collector, Prometheus & Grafana

Now let's look at the three tiny config files under [`deploy/observability/`](https://github.com/linhtch90/ariel-system/tree/main/deploy/observability) and how [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml) wires them together.

### 1. OpenTelemetry Collector ([`otel-collector-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/otel-collector-config.yaml))
Listens for OTLP telemetry pushed by Spring Boot on port `4318` (HTTP) or `4317` (gRPC), batches packets every `1s`, and exposes aggregated metrics on `:8889`:

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  batch:
    timeout: 1s
    send_batch_size: 1024

exporters:
  prometheus:
    endpoint: "0.0.0.0:8889"
  debug:
    verbosity: basic

service:
  pipelines:
    metrics:
      receivers: [otlp]
      processors: [batch]
      exporters: [prometheus]
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [debug]
```

### 2. Prometheus Scraper ([`prometheus.yml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/prometheus.yml))
Scrapes both the OpenTelemetry Collector (`:8889`) and `/actuator/prometheus` across all 7 Spring Boot microservices (`:8080` through `:8086`) every **5 seconds**:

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

*(Notice `host.docker.internal` paired with `extra_hosts: ["host.docker.internal:host-gateway"]` in `docker-compose.yml`—that clever trick lets Prometheus running inside a Docker container scrape microservices running directly on your Linux/Mac/Windows host via `./gradlew bootRun`!)*

### 3. Auto-Provisioned Grafana ([`grafana-datasources.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/grafana-datasources.yaml))
Instead of clicking through wizard screens every time you start Docker, mounting this 9-line file into `/etc/grafana/provisioning/datasources/` pre-connects Grafana (`:3000`) to Prometheus (`http://prometheus:9090`) automatically on first boot!

```yaml
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: true
```

---

## 4. Hands-On: Launch the Monitoring Stack & Query Live Metrics!

Try this right now on your machine:

```bash
# 1. Start OpenTelemetry Collector, Prometheus, and Grafana via Docker Compose
docker compose up -d otel-collector prometheus grafana

# 2. In another terminal, start one microservice (e.g., Risk Engine on :8082)
./gradlew :services:ariel-risk-engine:bootRun
```

Now inspect your live monitoring pipeline:
1. **Raw Actuator Health**: Open `http://localhost:8082/actuator/health` — you will see `"status": "UP"` along with liveness and readiness groups.
2. **Raw Prometheus Metrics**: Open `http://localhost:8082/actuator/prometheus` — watch Micrometer expose JVM memory, HTTP latency buckets, and Resilience4j counters!
3. **Prometheus UI (`http://localhost:9090`)**: Go to **Status -> Targets** to see `host.docker.internal:8082` marked **UP**, then try these 3 beginner **PromQL** queries:
   - **Requests Per Second (RPS)**: `rate(http_server_requests_seconds_count[1m])`
   - **Error Rate (`5xx` responses)**: `rate(http_server_requests_seconds_count{status=~"5.."}[1m])`
   - **Circuit Breaker State**: `resilience4j_circuitbreaker_state`
4. **Grafana UI (`http://localhost:3000`)**: Opens directly (anonymous admin enabled for local dev, or login `admin` / `ariel`) with the **Prometheus** datasource already green and ready to chart!

---

## Series Navigation & Where to Go Next

You now know how to wire professional observability across every Spring Boot microservice you build!

In **Part 8 (our Series Finale)**, we will tie everything together: **how to test and run microservices locally on your laptop without drowning in 12 terminal windows**, plus a complete **Graduation Roadmap** into Project Ariel's advanced Staff-Engineer series!

- **Previous in Series 0**: [<- Part 6 — Batch Jobs & Timer Handling in Microservices](./part-06-batch-jobs-and-timer-handling.md)
- **Next in Series 0**: [Part 8 — Testing & Running Microservices on Your Laptop (Plus Your Graduation Roadmap) ->](./part-08-testing-and-running-microservices-locally.md)
- **Senior Companion Deep-Dive**: [Series 1, Part 5 — Wiring the Cloud-Native Nervous System: Resilience4j, Micrometer, OpenTelemetry, Prometheus, Grafana & KEDA](../series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md)
