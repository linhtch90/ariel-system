---
trigger: always_on
description: Verified Java 25, Spring Boot 4.1.2, Spring Batch 6.0.6, Jackson 3, and Gradle 9.5 Groovy engineering standards and pitfalls for Project Ariel.
---

# Java 25, Spring Boot 4.1.2, Spring Batch 6 & Gradle 9.5 Engineering Standards (Verified Lessons)

This rule file captures the battle-tested conventions, API specifics, and pitfalls verified while building, benchmarking, and hardening **Project Ariel** on **OpenJDK 25.0.3+ LTS**, **Spring Boot v4.1.2 (Spring Framework 7.0 / Jackson 3)**, **Spring Batch v6.0.6**, and **Gradle 9.5.0**.

---

## 1. Gradle 9.5 Groovy Build & Git/CI Conventions (`buildSrc`, `.gitignore`, `.github`)

- **Convention Plugins First**:
  - Library modules (`libs/*`) MUST apply `id 'ariel.java25-conventions'`.
  - Microservice modules (`services/*`) MUST apply `id 'ariel.spring-boot-service'`.
- **Mandatory Gradle 9.5 + Java 25 Settings** (configured in [`buildSrc/src/main/groovy/ariel.java25-conventions.gradle`](../../buildSrc/src/main/groovy/ariel.java25-conventions.gradle)):
  1. **JUnit Platform Launcher**: Gradle 9.5 requires explicit `testRuntimeOnly 'org.junit.platform:junit-platform-launcher'` alongside `useJUnitPlatform()`.
  2. **Preview Flag (`--enable-preview`)**: Required in Java 25 for `StructuredTaskScope` (JEP 505). Must be passed to `JavaCompile`, `Test`, and `JavaExec`/`bootRun`.
  3. **Generational ZGC (`-XX:+UseZGC`)**: In Java 24/25+, ZGC is generational by default (the legacy `-XX:+ZGenerational` flag was removed in JDK 24/25; pass only `-XX:+UseZGC`).
- **Git & GitHub Actions CI Guardrails**:
  - In [`.gitignore`](../../.gitignore), `!gradle/wrapper/gradle-wrapper.jar` MUST appear **after** `*.jar` (later `.gitignore` rules override earlier rules), ensuring CI runners always have `gradle-wrapper.jar`.
  - In [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml), always use **Node.js 24-native** GitHub Actions major versions (`actions/checkout@v6`, `actions/setup-java@v5`, `gradle/actions/setup-gradle@v6`, `actions/upload-artifact@v6`) to avoid Node 20 deprecation warnings.

```groovy
tasks.withType(JavaCompile).configureEach {
    options.encoding = 'UTF-8'
    options.compilerArgs.addAll(['-parameters', '--enable-preview'])
}

tasks.withType(Test).configureEach {
    useJUnitPlatform()
    jvmArgs('--enable-preview', '-XX:+UseZGC')
}
```

---

## 2. Verified Java 25 Concurrency & Language APIs

- **Structured Concurrency (`StructuredTaskScope` — JEP 505 in Java 25)**:
  - **DO NOT** use the removed Java 21 constructor `new StructuredTaskScope.ShutdownOnFailure()`.
  - **ALWAYS** use the Java 25 static factory `StructuredTaskScope.open(Joiner, configFunction)`:
    ```java
    try (var scope = StructuredTaskScope.open(
            StructuredTaskScope.Joiner.<Double>awaitAllSuccessfulOrThrow(),
            cf -> cf.withName("risk-evaluation-scope")
                    .withTimeout(Duration.ofMillis(deadlineMillis)))) {

        var velocityTask = scope.fork(() -> evaluateAccountVelocity(request));
        var ruleTask     = scope.fork(() -> evaluateTenantRules(request));
        var anomalyTask  = scope.fork(() -> evaluateAnomalyHeuristics(request));

        scope.join();
        double result = velocityTask.get() + ruleTask.get() + anomalyTask.get();
    }
    ```
- **Scoped Values (`ScopedValue<T>` — JEP 506 Final in Java 25)**:
  - Bind via `ScopedValue.where(RequestContextHolder.CONTEXT, context).call(() -> ...)` or `.run(() -> ...)`.
  - Child virtual threads forked inside `StructuredTaskScope` automatically inherit the parent's `ScopedValue` bindings with zero copying.
- **Stream Gatherers (`Gatherers` — JEP 485 Final in Java 24/25)**:
  - Use `validEvents.stream().gather(Gatherers.windowFixed(microBatchWindowSize)).toList()` for in-stream and staging micro-batching.
- **Records, Sealed Interfaces, Record Patterns & Unnamed Variables (`_`)**:
  - Model domain outcomes and `@ConfigurationProperties` (`ArielResilienceProperties`) as `record` types or `sealed interface` hierarchies and process them with exhaustive `switch` expressions (no `default:` branch) using unnamed pattern variables (`_`).
- **Java 25 Classfile Version (`69.0`) & Architectural Governance**:
  - Java 25 produces classfile major version `69` (`65535` with `--enable-preview`), which breaks older shaded ASM libraries (such as `archunit:1.4.0`). Use Java 25 native reflection (`Class.isRecord()`, `Class.isSealed()`) or `java.lang.classfile.ClassFile` (JEP 484) in [`ArielArchitectureGovernanceTest`](../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java).

---

## 3. Verified Spring Boot 4.1.2 (Spring Framework 7 / Jackson 3) & Spring Batch 6.0.6 Specifics

- **Modular Starters in Spring Boot 4.1.2**:
  - Web MVC: `org.springframework.boot:spring-boot-starter-webmvc` (and `spring-boot-starter-webmvc-test` for `@AutoConfigureMockMvc`).
  - Declarative HTTP / `RestClient`: `org.springframework.boot:spring-boot-starter-restclient`.
  - Flyway: `org.springframework.boot:spring-boot-starter-flyway` + `org.flywaydb:flyway-database-postgresql`.
  - OpenTelemetry: `org.springframework.boot:spring-boot-starter-opentelemetry`.
- **Jackson 3 (`tools.jackson.databind`)**:
  - Spring Boot 4.1.2 uses **Jackson 3** (`tools.jackson.databind.json.JsonMapper`), while annotations (`@JsonTypeInfo`, `@JsonSubTypes`) remain in `com.fasterxml.jackson.annotation.*`.
  - On `tools.jackson.databind.JsonNode`, `asText(String)` is deprecated in Jackson 3—always use **`asString(defaultValue)`** instead.
- **Spring Framework 7 `HttpHeaders` API Change**:
  - `org.springframework.http.HttpHeaders` no longer extends `MultiValueMap` (`addIfAbsent` is removed). Use `request.getHeaders().set(headerName, value)` inside `org.springframework.http.client.ClientHttpRequestInitializer`.
- **Spring Boot 4.1.2 Package Relocations**:
  - `@EntityScan`: `org.springframework.boot.persistence.autoconfigure.EntityScan`
  - `@AutoConfigureMockMvc`: `org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc`
  - Bean mocking in tests: `@MockitoBean` (`org.springframework.test.context.bean.override.mockito.MockitoBean`)
- **Spring Batch 6.0.6 (`spring-boot-starter-batch-jdbc`)**:
  - Item/infrastructure types (`ItemReader`, `ItemProcessor`, `ItemWriter`, `Chunk`, `ExecutionContext`, `RepeatStatus`) reside under `org.springframework.batch.infrastructure.*`.
  - `JobParametersBuilder` is in `org.springframework.batch.core.job.parameters.JobParametersBuilder`; `Partitioner` is in `org.springframework.batch.core.partition.Partitioner`.
  - Always call `.faultTolerant()` explicitly on `ChunkOrientedStepBuilder` when configuring `.skip(...)` / `.retry(...)`, and set `spring.batch.job.enabled=false` when multiple `Job` beans exist in the application context.
  - Wrap dead-letter DB persistence inside `SkipListener` (`BatchDeadLetterSkipListener`) in a `TransactionTemplate` with **`PROPAGATION_REQUIRES_NEW`** so dead-letter audit rows survive chunk transaction rollbacks.
  - Namespace service-specific Flyway migrations (e.g., `classpath:db/batch-migration` with `flyway_batch_schema_history`) so multi-service test classpaths never collide on `V1__*.sql`.

---

## 4. Multi-Pod Concurrency, Polyglot Adapters & Offline Test Determinism

- **Multi-Pod Outbox & Near-Cache Coherence**:
  - Poll unpublished outbox batches using `OutboxEventRepository.lockNextUnpublishedBatch(Pageable)` (`@Lock(LockModeType.PESSIMISTIC_WRITE)` + `@QueryHint(name = "jakarta.persistence.lock.timeout", value = "-2")` / `FOR UPDATE SKIP LOCKED`) and await `sendFuture.get(timeoutMs, MILLISECONDS)` before calling `event.markPublished(...)`.
  - Gate background broker/socket listeners (`RedisMessageListenerContainer` via `ariel.cache.pubsub.enabled=true` and `CqlSession` via `ariel.scylla.enabled=true`) behind `@ConditionalOnProperty` and depend on `org.springframework.data:spring-data-cassandra` (rather than `spring-boot-starter-data-cassandra`) so offline `@SpringBootTest` contexts never hang attempting eager socket connections.
- **Deterministic Tests Regardless of Running Local Containers**:
  - Always include `"management.otlp.metrics.export.enabled=false"` in `@SpringBootTest(properties = ...)`.
  - Always generate unique per-run `UUID` keys (e.g., `"idem-http-" + UUID.randomUUID()`) for idempotency and tenant state in HTTP integration tests so tests do not collide with 24-hour TTL keys if a developer has a live Redis container running on `localhost:6379`.
