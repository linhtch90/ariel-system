---
title: "Monitoring & Centralized Logging from Scratch: Prometheus, OpenTelemetry, Loki & Grafana"
published: false
description: "Set up Spring Boot 4 monitoring and centralized log checking using Actuator, Micrometer, OpenTelemetry, Prometheus, Grafana Loki, and LogQL."
tags: beginners, springboot, monitoring, devops
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/scaling-resilience-topology.png
---

When you build your first single-server Spring Boot app, "monitoring and debugging" usually means watching `System.out.println` scroll past in one IDE terminal.

The day you launch **7 microservices** (like `:8080` through `:8086` in [**Project Ariel**](https://github.com/linhtch90/ariel-system)), watching terminal logs stops working immediately:
- *"Which of the 7 services is causing checkout latency to spike from `12ms` to `400ms`?"*
- *"A customer got an error (`correlationId = 8f19d02a-...`)—how do I search logs across all 7 microservices in one screen without SSH-ing into 20 containers?"*
- *"Did a Resilience4j Circuit Breaker trip OPEN, or did a poison-pill message land in the Dead-Letter Queue?"*

In **Part 7**, we will demystify **both Metrics and Centralized Log Collection** in a modern Spring Boot stack—**Actuator, Micrometer, OpenTelemetry Collector, Prometheus, Grafana Loki, and Grafana**—and walk through how they are wired into Project Ariel so you can trace down any issue in seconds.

{% github linhtch90/ariel-system %}

---

## 1. Who Does What? (Metrics + Centralized Logs in One Picture)

Beginners often get overwhelmed because six tool names appear together. Here is the simplest way to picture each tool's exact job:

```text
 ┌────────────────────────────────────────────────────────────────────────────┐
 │ Your 7 Spring Boot Microservices (:8080 .. :8086)                          │
 │  • Actuator      = Exposes /actuator/health & /actuator/prometheus URLs    │
 │  • Micrometer    = The "speedometer" inside Java counting RPS & timers     │
 │  • OTel Logback  = Ships correlated SLF4J logs (corrId, tenantId) to :4318 │
 └──────────────┬───────────────────────────────────────────┬─────────────────┘
                │ Push OTLP Metrics, Traces & Logs (:4318)  │ Scrape every 5s
                ▼                                           │ (/actuator/prometheus)
    ┌────────────────────────┐                              │
    │ OpenTelemetry Collector│                              │
    ├─── Logs (/otlp) ───────┼──► ┌──────────────────────┐  │
    └─── Metrics (:8889) ────┼─┐  │ Grafana Loki (:3100) │  │
                             │ │  │ Centralized Logs DB  │  │
                             │ │  └──────────┬───────────┘  │
                             ▼ ▼             │              ▼
                       ┌─────────────────────┼───────────────┐
                       │ Prometheus (:9090)  │               │
                       │ Time-series numbers │               │
                       └──────────┬──────────┘               │
                                  │ PromQL       LogQL       │
                                  ▼              ▼           │
                            ┌─────────────────────────┐      │
                            │ Grafana (:3000)         │      │
                            │ Charts + Log Explorer!  │      │
                            └─────────────────────────┘
```

- **Prometheus (`:9090`)** answers **"WHAT broke and WHEN?"** (*"Error rate jumped to 4% at 14:02 UTC on `ariel-ingestion-service`."*).
- **Grafana Loki (`:3100`)** answers **"WHY did it break?"** (*"Show me every log line across all 7 microservices for `correlationId = corr-val-400`!"*). Think of Loki as "Prometheus for logs"—far lighter and faster to run on a laptop or Kubernetes cluster than a heavy Elasticsearch (ELK) cluster!
- **OpenTelemetry (OTel) Collector (`:4318`)** is the universal traffic router receiving logs, traces, and metrics from your apps and forwarding logs straight into Loki and metrics into Prometheus.
- **Grafana (`:3000`)** is your single browser UI where you view live charts *and* search centralized logs side by side.

---

## 2. Step 1: Integrating Metrics & Centralized Logging in Spring Boot

How do we wire all 7 microservices cleanly without copy-pasting boilerplate into every module?

### A. Shared Build Starters ([`ariel.spring-boot-service.gradle`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.spring-boot-service.gradle))
Every microservice automatically inherits Actuator, OpenTelemetry (which includes `opentelemetry-sdk-logs` + `OtlpHttpLogRecordExporter` in Spring Boot 4.1.2!), and Prometheus:

```groovy
dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-webmvc'
    implementation 'org.springframework.boot:spring-boot-starter-actuator'
    implementation 'org.springframework.boot:spring-boot-starter-opentelemetry'
    implementation 'io.micrometer:micrometer-registry-prometheus'
}
```

### B. Bridging SLF4J/Logback + Java 25 `ScopedValue` Into OpenTelemetry Logs
Raw logs are useless in microservices if you can't link them to a specific customer request. In `libs/ariel-observability-starter`, three small classes work together automatically:

1. **[`ScopedValueCorrelationFilter.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ScopedValueCorrelationFilter.java)**: Binds `X-Correlation-Id`, `X-Tenant-Id`, and `Idempotency-Key` into **both** Java 25 `ScopedValue` and SLF4J `MDC` (and cleans up `MDC` in a `finally` block).
2. **[`ArielOpenTelemetryLogbackAppender.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielOpenTelemetryLogbackAppender.java)**: Attaches to Logback's root logger and forwards every SLF4J log event (`INFO`, `WARN`, `ERROR`, stack traces, and structured `log.atWarn().addKeyValue(...)` fields) into Spring Boot's OpenTelemetry `LoggerProvider`!
   - *Bonus Java 25 superpower*: Because `ThreadLocal` `MDC` does not automatically copy when you fork child Virtual Threads inside `StructuredTaskScope`, our appender reads `RequestContextHolder.CONTEXT` (`ScopedValue`) directly—so **even parallel child Virtual Threads tag their logs with `correlationId` and `tenantId`**!
3. **[`ArielStructuredLogCustomizer.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielStructuredLogCustomizer.java)**: Enriches Spring Boot 4's native Elastic Common Schema (`ARIEL_LOG_FORMAT=ecs`) JSON console output in Kubernetes pods with the exact same `correlationId` and `tenantId` fields.

### C. Service Configuration (`application.yml`)
In each service's [`application.yml`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/resources/application.yml), a few clean lines enable correlated logs, OTLP log export to `:4318/v1/logs`, Prometheus scraping, and Kubernetes health probes:

```yaml
logging:
  structured:
    format:
      console: ${ARIEL_LOG_FORMAT:}   # Human-readable locally; set ARIEL_LOG_FORMAT=ecs in K8s for JSON!
  pattern:
    correlation: "[${spring.application.name},%X{traceId:-},%X{spanId:-},corr=%X{correlationId:-},tenant=%X{tenantId:-}] "

management:
  opentelemetry:
    logging:
      export:
        otlp:
          endpoint: ${OTEL_EXPORTER_OTLP_LOGS_ENDPOINT:http://localhost:4318/v1/logs}
  endpoints:
    web:
      exposure:
        include: health,info,prometheus,metrics
  endpoint:
    health:
      probes:
        enabled: true
```

---

## 3. Step 2: Setting Up OTel Collector, Loki, Prometheus & Grafana

Now inspect [`deploy/observability/`](https://github.com/linhtch90/ariel-system/tree/main/deploy/observability) and [`docker-compose.yml`](https://github.com/linhtch90/ariel-system/blob/main/docker-compose.yml) to see how all four containers connect.

### 1. Grafana Loki 3.2 ([`loki-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/loki-config.yaml))
Loki 3 natively accepts OpenTelemetry logs at `http://loki:3100/otlp`. Enabling `allow_structured_metadata: true` indexes `service.name` as a fast label while storing high-cardinality fields (`correlationId`, `tenantId`, `errorCode`, `exception.type`) as **Structured Metadata**:

```yaml
limits_config:
  allow_structured_metadata: true
  retention_period: 168h
  otlp_config:
    resource_attributes:
      attributes_config:
        - action: index_label
          attributes:
            - service.name
```

### 2. OpenTelemetry Collector ([`otel-collector-config.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/otel-collector-config.yaml))
Receives OTLP HTTP (`:4318`) and gRPC (`:4317`) from all 7 microservices, batches packets every `1s`, exports metrics to `:8889` for Prometheus, and ships logs directly to `http://loki:3100/otlp`:

```yaml
exporters:
  prometheus:
    endpoint: "0.0.0.0:8889"
  otlphttp/loki:
    endpoint: "http://loki:3100/otlp"
    tls:
      insecure: true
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
    logs:
      receivers: [otlp]
      processors: [batch]
      exporters: [otlphttp/loki, debug]
```

### 3. Prometheus ([`prometheus.yml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/prometheus.yml)) & Grafana ([`grafana-datasources.yaml`](https://github.com/linhtch90/ariel-system/blob/main/deploy/observability/grafana-datasources.yaml))
Prometheus scrapes `/actuator/prometheus` across `host.docker.internal:8080`–`:8086` every `5s`, and `grafana-datasources.yaml` pre-wires **both `Prometheus` and `Loki`** into Grafana on first boot—zero manual UI clicks required!

---

## 4. Hands-On Walkthrough: Trace Down a Real Error by Checking Logs!

Let's practice debugging an issue like an on-call engineer right now:

```bash
# 1. Start Loki, OpenTelemetry Collector, Prometheus, and Grafana
docker compose up -d loki otel-collector prometheus grafana

# 2. Start a microservice (e.g., Risk Engine on :8082)
./gradlew :services:ariel-risk-engine:bootRun

# 3. Trigger an intentional validation error with a custom Correlation ID!
curl -i -X POST http://localhost:8082/api/v1/risk/evaluate \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: trace-bug-9001" \
  -H "X-Tenant-Id: tenant-demo" \
  -d '{"tenantId":"tenant-demo","accountId":"","amount":-10}'
```

Notice the `HTTP 400` `ProblemDetail` JSON returned to the client carries `"correlationId": "trace-bug-9001"`. Now trace it down in **Grafana (`http://localhost:3000/explore`)**:

1. **Check Centralized Logs (Select `Loki` datasource in Grafana Explore)**:
   - **Find every log across all 7 microservices for this single request**:
     ```logql
     {service_name=~"ariel-.*"} | correlationId = "trace-bug-9001"
     ```
   - **Find all warnings, business rejections, or open circuit breakers**:
     ```logql
     {service_name=~"ariel-.*"} | errorCode != ""
     ```
   - **Check Dead-Letter Queue poison-pill alerts in Stream & Batch services**:
     ```logql
     {service_name=~"ariel-(stream|batch)-processor"} |= "poison-pill"
     ```
2. **Check Live Metrics (Select `Prometheus` datasource or `http://localhost:9090`)**:
   - **Requests Per Second (RPS)**: `rate(http_server_requests_seconds_count[1m])`
   - **Error Rate (`4xx`/`5xx`)**: `rate(http_server_requests_seconds_count{status=~"[45].."}[1m])`
   - **Circuit Breaker State**: `resilience4j_circuitbreaker_state`

---

## Series Navigation & Where to Go Next

You now have a complete, production-grade **Metrics + Traces + Centralized Logging** pipeline!

In **Part 8 (our Series Finale)**, we will tie everything together: **how to test and run microservices locally on your laptop without drowning in 12 terminal windows**, plus a complete **Graduation Roadmap** into Project Ariel's advanced Staff-Engineer series!

- **Previous in Series 0**: [<- Part 6 — Batch Jobs & Timer Handling in Microservices](./part-06-batch-jobs-and-timer-handling.md)
- **Next in Series 0**: [Part 8 — Testing & Running Microservices on Your Laptop (Plus Your Graduation Roadmap) ->](./part-08-testing-and-running-microservices-locally.md)
- **Senior Companion Deep-Dive**: [Series 1, Part 5 — Wiring the Cloud-Native Nervous System: Resilience4j, OpenTelemetry, Loki, Prometheus, Grafana & KEDA](../series-1-anatomy-of-the-stack/part-05-observability-resilience-and-keda.md)
