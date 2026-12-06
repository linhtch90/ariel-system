# Phase 1 Prompt — Bootstrap Gradle 9.5 Groovy Monorepo, Shared Starters & Local Stack

```markdown
Act as `java-microservice-engineer` and `cloud-architect`.
Follow the rules in `AGENTS.md` and `.agents/rules/java25-springboot4-standards.md`.

Task: Bootstrap the **Project Ariel** Gradle 9.5 Groovy multi-module monorepo:
1. Create `settings.gradle`, root `build.gradle`, and `buildSrc` convention plugins (`ariel.java25-conventions.gradle`, `ariel.spring-boot-service.gradle`) configured for **Java 25** (`--enable-preview`, `-XX:+UseZGC`, `junit-platform-launcher`) and **Spring Boot v4.1.2**.
2. Create `gradle/libs.versions.toml` defining centralized versions (Spring Boot 4.1.2, Resilience4j 2.3.0 + Micrometer, Caffeine 3.2.0, Spring Data Redis/JPA/Cassandra, Spring Kafka, OpenTelemetry).
3. Create the 4 shared platform starters under `libs/`:
   - `libs/ariel-common-domain`: Pure Java 25 `record` DTOs, `ScopedValue<RequestContext>` (`RequestContextHolder`), `sealed interface RiskDecision`, and `ArielBusinessException`.
   - `libs/ariel-observability-starter`: `ScopedValueCorrelationFilter`, outbound `ClientHttpRequestInitializer` header propagation, RFC 9457 `GlobalProblemDetailExceptionHandler`, and Micrometer-bound `CircuitBreakerRegistry` / `BulkheadRegistry` (`ArielResilienceProperties`).
   - `libs/ariel-cache-starter`: `TwoTierNearCache` (L1 Caffeine + L2 Redis + single-flight stampede protection), `NearCacheInvalidationSubscriber` (Redis Pub/Sub), and Lua `RedisIdempotencyService`.
   - `libs/ariel-outbox-starter`: `OutboxEventEntity`, `OutboxEventRepository` (`FOR UPDATE SKIP LOCKED`), `TransactionalOutboxPublisher` (`Propagation.MANDATORY`), and `OutboxRelayWorker` (verified Kafka `acks=all`).
4. Create `docker-compose.yml` and `deploy/observability/*` for local cloud-native infrastructure:
   - PostgreSQL 17, Valkey/Redis 8, Apache Kafka (KRaft 3.9), ScyllaDB, ClickHouse, OpenTelemetry Collector (`:4318`), Prometheus (`:9090`), and Grafana (`:3000`).
```
