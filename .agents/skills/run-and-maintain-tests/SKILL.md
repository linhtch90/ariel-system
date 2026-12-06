---
name: run-and-maintain-tests
description: >-
  Use this skill when writing, running, debugging, or extending unit tests,
  Spring Boot 4.1.2 MockMvc/JPA/SpringBatch integration tests, architectural governance tests,
  or high-load and chaos engineering tests in the Ariel monorepo.
---

# Skill: Write, Run & Maintain Tests in Project Ariel

Use this runbook whenever adding or troubleshooting tests across `libs/*`, `services/*`, or `tests:ariel-load-and-chaos-tests`.

## 1. Key Commands
- Run all unit, integration, architecture, load, batch, and chaos tests across all 12 modules:
  ```bash
  ./gradlew check
  ```
- Force re-execution of all tests (e.g., for latency & batch benchmarking):
  ```bash
  ./gradlew check --rerun-tasks
  ```
- Run a single module or single test class:
  ```bash
  ./gradlew :services:ariel-ledger-service:test --tests "*LedgerCommandServiceIntegrationTest"
  ```
- Audit AI customization frontmatter/links and run Java 25 architectural governance via [verify-ai-and-arch.sh](./scripts/verify-ai-and-arch.sh):
  ```bash
  .agents/skills/run-and-maintain-tests/scripts/verify-ai-and-arch.sh --with-gradle
  ```

## 2. Verified Spring Boot 4.1.2, Spring Batch 6 & Java 25 Testing Idioms

1. **Spring Boot 4.1.2 & Jackson 3 Imports**:
   - `@AutoConfigureMockMvc`: `import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;` (requires `testImplementation libs.spring.boot.starter.webmvc.test`).
   - `@MockitoBean`: `import org.springframework.test.context.bean.override.mockito.MockitoBean;` (replaces removed `@MockBean`).
   - Jackson 3 `JsonMapper`: `import tools.jackson.databind.json.JsonMapper;` (use `JsonNode.asString("0")`, not deprecated `asText(String)`).
2. **Preventing Hangs & State Collisions (Whether Docker Is Stopped OR Running!)**:
   - Always add `"management.otlp.metrics.export.enabled=false"` to `@SpringBootTest(properties = ...)`.
   - **Unique Per-Run Keys Against Live Redis**: Always generate unique keys via `UUID.randomUUID()` (e.g., `"idem-http-" + UUID.randomUUID()` and `"tenant-dashboard-" + UUID.randomUUID()`) in `@SpringBootTest` HTTP tests! Otherwise, if a developer has a live Redis container running on `localhost:6379`, a 24h TTL key from an earlier test run will return an unexpected `200 OK` replay instead of `202 Accepted`.
   - **Gate Eager Broker Listeners**: Keep `RedisMessageListenerContainer` (`ariel.cache.pubsub.enabled`) and `CqlSession` (`ariel.scylla.enabled`) gated by `@ConditionalOnProperty` (default `false`), and mock `KafkaTemplate` / `StringRedisTemplate` via `@MockitoBean` in JPA/SpringBatch slice tests.
   - **Namespace Flyway Histories**: When multiple services share a test classpath (`tests:ariel-load-and-chaos-tests`), keep service-specific migrations in distinct directories/history tables (e.g., `classpath:db/batch-migration` + `flyway_batch_schema_history`) and set `spring.batch.job.enabled=false`.
3. **Testing `OutboxRelayWorker` & `ScopedValue<RequestContext>`**:
   - Stub `outboxRepository.lockNextUnpublishedBatch(any(Pageable.class))` (not `findUnpublishedBatch`) when unit-testing `OutboxRelayWorker`.
   - Wrap use-case invocations in `RequestContextHolder.callWith(ctx, () -> ...)` or `runWith(ctx, () -> ...)`.
4. **Java 25 Classfile Version (`69.0`) & Architectural Governance**:
   - Register every new `@RestController`, `@Service`, `@Component`, and domain/config `record` or `sealed interface` in [`ArielArchitectureGovernanceTest.java`](../../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java) (uses Java 25 native reflection rather than old shaded ASM scanners).
