---
name: resilience-and-scaling-audit
description: >-
  Use this skill when auditing or configuring fault tolerance (Resilience4j + Micrometer),
  horizontal autoscaling (Kubernetes HPA / CronJob / KEDA), AppCDS containerization,
  and running high-load, batch, or chaos benchmarks.
---

# Skill: Cloud-Native Resilience, Horizontal Scaling & Chaos Audit

Use this checklist and reference guide to verify fault tolerance, observability metrics, capacity limits, and autoscaling behavior across Ariel microservices.

## 1. Reference Implementations in the Repository
- **Externalized & Micrometer-Bound Resilience4j**:
  - [`ArielResilienceProperties.java`](../../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielResilienceProperties.java)
  - [`ArielObservabilityAutoConfiguration.java`](../../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) (`TaggedCircuitBreakerMetrics` & `TaggedBulkheadMetrics`)
- **Perimeter Rate Limiter**: [`RedisTokenBucketRateLimiter.java`](../../../services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java)
- **Protected Fast-Path Orchestration**: [`IngestionOrchestrationUseCase.java`](../../../services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java)
- **`StructuredTaskScope` Deadline Cancellation**: [`ParallelRiskEvaluationService.java`](../../../services/ariel-risk-engine/src/main/java/io/ariel/risk/service/ParallelRiskEvaluationService.java)
- **RFC 9457 `ProblemDetail` Error Mapping & Centralized OTLP Logging**:
  - [`GlobalProblemDetailExceptionHandler.java`](../../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java)
  - [`ArielLoggingProperties.java`](../../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielLoggingProperties.java) & [`ArielOpenTelemetryLogbackAppender.java`](../../../libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielOpenTelemetryLogbackAppender.java)
- **Containerization, Observability & K8s Manifests**:
  - [`deploy/docker/Dockerfile.java25-cds`](../../../deploy/docker/Dockerfile.java25-cds) (Layered Boot + AppCDS + ZGC)
  - [`deploy/observability/`](../../../deploy/observability/) (OTel Collector, Grafana Loki 3.2, Prometheus, Grafana)
  - [`deploy/k8s/ariel-deployments-and-hpa.yaml`](../../../deploy/k8s/ariel-deployments-and-hpa.yaml)
  - [`deploy/k8s/ariel-keda-kafka-scaler.yaml`](../../../deploy/k8s/ariel-keda-kafka-scaler.yaml)
  - [`deploy/k8s/ariel-batch-cronjob-and-keda.yaml`](../../../deploy/k8s/ariel-batch-cronjob-and-keda.yaml)

## 2. Resilience4j & Virtual Thread Tuning Rules
1. **Inject Spring-Managed Registries & Use `SemaphoreBulkhead`**:
   - Inject `CircuitBreakerRegistry` and `BulkheadRegistry` from `libs:ariel-observability-starter` (never instantiate isolated `ofDefaults()` registries in production beans) so all state transitions export to `/actuator/prometheus`.
   - Always use `SemaphoreBulkhead` (never `ThreadPoolBulkhead`) on Java 25 Virtual Threads.
2. **Benchmark Concurrency Alignment**:
   - In [`HighLoadLatencyBenchmarkTest.java`](../../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/HighLoadLatencyBenchmarkTest.java), bound concurrent virtual users (`new Semaphore(64)`) below the `500`-permit `SemaphoreBulkhead` to measure sustained throughput (`>20,000 RPS`, `<15ms P99`).
   - Keep CI throughput assertion floors tolerant of noisy 2-vCPU GitHub Actions VMs (`> 1,000` RPS/rec-per-sec) while logging exact wall-clock throughput and P50/P95/P99 numbers.
3. **JVM Runtime Flags**:
   - Pass `--enable-preview -XX:+UseZGC` (ZGC is generational by default in Java 25; never pass the removed `-XX:+ZGenerational` flag).

## 3. Running Automated Load, Batch, Limits & Chaos Verification
1. Execute the bundled audit & benchmark runner [run-resilience-benchmarks.sh](./scripts/run-resilience-benchmarks.sh) (runs Micrometer Resilience4j starter tests + `10k` VT load + `50k` 8-partition batch + limit-saturation + 4 Chaos experiments):
   ```bash
   .agents/skills/resilience-and-scaling-audit/scripts/run-resilience-benchmarks.sh
   ```
2. Execute the 4-suite **Performance Engineering & Java 25 JFR Profiling Lab** [run-perf-engineering-lab.sh](./scripts/run-perf-engineering-lab.sh) (`HdrHistogram` Coordinated Omission `P99.99`, `jdk.VirtualThreadPinned == 0` / ZGC `.jfr` capture, SQL `EXPLAIN` index gates, and USL saturation sweep):
   ```bash
   .agents/skills/resilience-and-scaling-audit/scripts/run-perf-engineering-lab.sh
   ```
3. Execute the external Open-Loop (`ramping-arrival-rate`) Grafana k6 HPA/KEDA autoscaling spike test:
   ```bash
   k6 run tests/k6/ariel-scale-and-chaos.js
   ```
