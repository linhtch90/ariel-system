# Phase 4 Prompt — Resilience Audit, AppCDS Containers, K8s Autoscaling, CI & Chaos Benchmarks

```markdown
Act as `sre-resilience-auditor` and activate the `resilience-and-scaling-audit` and `run-and-maintain-tests` skills.

Task: Harden **Project Ariel** for production cloud-native operations and verify limits under load and failure:
1. Audit all outbound calls for Micrometer-bound Resilience4j `CircuitBreaker` and `SemaphoreBulkhead` (`ArielResilienceProperties`), `StructuredTaskScope` deadlines, and RFC 9457 `ProblemDetail` mapping.
2. Create production container, Kubernetes, and CI manifests:
   - `deploy/docker/Dockerfile.java25-cds`: Multi-stage layered Spring Boot + Java 25 AppCDS + Generational ZGC image running as unprivileged `ariel:10001`.
   - `deploy/k8s/ariel-deployments-and-hpa.yaml`: Multi-AZ `topologySpreadConstraints`, readiness/liveness/startup probes, graceful termination, and HPA (`3 -> 100` pods).
   - `deploy/k8s/ariel-keda-kafka-scaler.yaml` & `ariel-batch-cronjob-and-keda.yaml`: KEDA Kafka lag scaling (`3 -> 64` pods) and `00:15 UTC` EOD settlement `CronJob`.
   - `.github/workflows/ci.yml`: Node 24-native GitHub Actions CI running `./gradlew check --no-daemon` on Temurin JDK 25.
3. Implement `tests:ariel-load-and-chaos-tests` and `tests/k6/ariel-scale-and-chaos.js`:
   - `ArielArchitectureGovernanceTest` (Java 25 reflection governance across all 12 modules).
   - `HighLoadLatencyBenchmarkTest` (`10,000` concurrent Virtual Thread requests: `>20,000 RPS`, `<15ms P99`).
   - `HighVolumeBatchProcessingBenchmarkTest` (`50,000` bulk items + poison pills across 8 Virtual Thread partitions: `>20,000 records/sec` + EOD settlement).
   - `SystemLimitsAndBackpressureTest` & `ChaosFaultInjectionResilienceTest` (noisy-neighbor `429` throttling, bulkhead saturation, circuit-breaker trip, deadline cancellation, Redis blackout survival, and `ariel.dlq` poison-pill isolation).
```
