# Verification, Load & Chaos Suite Rules (`tests/*`)

These directory-scoped rules apply whenever writing, debugging, or extending tests under `tests/`.

## 1. Strict Offline & Live-Container Determinism
- Every JUnit 5 test in [`tests:ariel-load-and-chaos-tests`](ariel-load-and-chaos-tests) MUST pass deterministically **both** when Docker Compose is stopped and when live containers (`localhost:5432`, `:6379`, `:9092`, `:8123`, `:9042`) are actively running.
- Always include `"management.otlp.metrics.export.enabled=false"` in `@SpringBootTest(properties = ...)`.
- Always generate unique per-run keys with `UUID.randomUUID()` (e.g., `"idem-bench-" + UUID.randomUUID()`, `"tenant-" + UUID.randomUUID()`) so 24-hour Redis TTL state from prior runs never causes false `200 OK` idempotent replays or rate-limit collisions.

## 2. Spring Boot 4.1.2, Jackson 3 & Java 25 Test Idioms
- Use relocated Spring Boot 4.1.2 test annotations:
  - `@MockitoBean` (`org.springframework.test.context.bean.override.mockito.MockitoBean`)
  - `@AutoConfigureMockMvc` (`org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc`)
- Use Jackson 3 `tools.jackson.databind.json.JsonMapper` and `JsonNode.asString(...)`.
- Set `spring.batch.job.enabled=false` when booting multi-job Spring Batch contexts.
- Keep CI throughput assertions resilient to shared 2-vCPU CI runners (`> 1,000` RPS / records-per-sec floor) while logging exact wall-clock throughput and `P50`/`P95`/`P99` latencies.

## 3. Architectural Governance Maintenance
- Keep [`ArielArchitectureGovernanceTest.java`](ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java) using native Java 25 reflection (`Class.isRecord()`, `Class.isSealed()`) rather than shaded ASM scanners incompatible with classfile version `69.0`.
- Consult [run-and-maintain-tests](../.agents/skills/run-and-maintain-tests/SKILL.md) and [resilience-and-scaling-audit](../.agents/skills/resilience-and-scaling-audit/SKILL.md) before modifying benchmark concurrency permits or chaos fault thresholds.
