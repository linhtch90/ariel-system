---
name: scaffold-spring-service
description: >-
  Use this skill when creating or scaffolding a new microservice module in the
  Ariel System using Java 25, Spring Boot 4.1.2, and Gradle 9.5 Groovy DSL.
---

# Skill: Scaffold Spring Boot 4.1.2 & Java 25 Microservice

Follow this workflow whenever a new service module (e.g., an 8th microservice `services/ariel-notification-service` on Port `8087`) is added to the repository.

## Quick Automated Scaffolding (Recommended)
Run [scaffold-service.sh](./scripts/scaffold-service.sh) (supports `--dry-run` to preview files, enforces `ariel-*` naming and port `>= 8087`, generates `build.gradle`, Clean package directories, Virtual Thread `application.yml`, offline-safe `@SpringBootTest`, and `settings.gradle` registration):
```bash
.agents/skills/scaffold-spring-service/scripts/scaffold-service.sh --dry-run ariel-notification-service 8087 notification
.agents/skills/scaffold-spring-service/scripts/scaffold-service.sh ariel-notification-service 8087 notification
```

## Step 1: Register Module in `settings.gradle`
1. Open the root [`settings.gradle`](../../../settings.gradle) file.
2. Add `include 'services:<service-name>'` under the `services:*` section (ports `8080`–`8086` are assigned to the 7 core services; allocate `8087+` for new services).

## Step 2: Create `build.gradle` Using the Shared Convention Plugin
Create `services/<service-name>/build.gradle` applying `ariel.spring-boot-service` from `buildSrc` (configures Java 25, `--enable-preview`, `-XX:+UseZGC`, `spring-boot-starter-webmvc`, `actuator`, `validation`, `opentelemetry`, `prometheus`, and JUnit 5 + `webmvc-test`):

```groovy
plugins {
    id 'ariel.spring-boot-service'
}

dependencies {
    implementation project(':libs:ariel-common-domain')
    implementation project(':libs:ariel-observability-starter')
    implementation project(':libs:ariel-cache-starter')
    implementation libs.spring.boot.starter.restclient
}
```

## Step 3: Create Clean Package Layout
Create the standard package structure under `src/main/java/io/ariel/<service>/`:
- `web/` — `@RestController` endpoints (must reside in `..web` and never inject `Repository` interfaces directly).
- `usecase/` or `service/` — Business logic using constructor injection (never `@Autowired` field injection), Java 25 `StructuredTaskScope.open(...)`, `RequestContextHolder.current()`, and injected `CircuitBreakerRegistry` / `BulkheadRegistry` from `libs:ariel-observability-starter`.
- `client/` — Outbound declarative `@HttpExchange` interfaces backed by `RestClient`.
- `domain/` — Persistence entities (`@Entity`) and Spring Data repositories (`JpaRepository`). If adding Flyway migrations, namespace `spring.flyway.locations` and `spring.flyway.table` if the module will be imported alongside other DB services in `tests:ariel-load-and-chaos-tests`.

## Step 4: Configure `src/main/resources/application.yml`
Ensure Virtual Threads, Graceful Shutdown, and Actuator probes are enabled:
```yaml
server:
  port: 8087
  shutdown: graceful

spring:
  application:
    name: <service-name>
  threads:
    virtual:
      enabled: true
  lifecycle:
    timeout-per-shutdown-phase: 30s

logging:
  structured:
    format:
      console: ${ARIEL_LOG_FORMAT:}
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
      show-details: always
```

## Step 5: Register in `ArielArchitectureGovernanceTest` & Verify Build
1. Add the new module to [`tests/ariel-load-and-chaos-tests/build.gradle`](../../../tests/ariel-load-and-chaos-tests/build.gradle) and register its controllers/services in [`ArielArchitectureGovernanceTest.java`](../../../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java).
2. Run `./gradlew :services:<service-name>:check :tests:ariel-load-and-chaos-tests:test` to verify compilation, tests, and architectural governance.
