# Microservices Directory Rules (`services/*`)

These directory-scoped rules apply whenever creating, modifying, or reviewing microservice modules under `services/`.

## 1. Module & Port Registry
- Apply `id 'ariel.spring-boot-service'` in every `services/<name>/build.gradle` (never hardcode dependency versions; use `gradle/libs.versions.toml`).
- Assigned ports: `ariel-edge-gateway` (`:8080`), `ariel-ingestion-service` (`:8081`), `ariel-risk-engine` (`:8082`), `ariel-ledger-service` (`:8083`), `ariel-stream-processor` (`:8084`), `ariel-query-service` (`:8085`), `ariel-batch-processor` (`:8086`). Allocate `8087+` for new services (see [scaffold-spring-service](../.agents/skills/scaffold-spring-service/SKILL.md)).

## 2. Strict Boundary & Package Rules
- **Zero Cross-Service Imports**: A service under `services/*` must NEVER depend on another `services/*` module. Shared DTOs, events, and `RiskDecision` contracts belong in [`libs:ariel-common-domain`](../libs/ariel-common-domain).
- **Package Layering**:
  - `..web`: `@RestController` endpoints only; never inject Spring Data `Repository` interfaces directly into controllers; return/surface errors as RFC 9457 `ProblemDetail`.
  - `..usecase` / `..service`: Constructor injection only (`private final` fields, zero `@Autowired` field injection). Use `StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(), cf -> cf.withTimeout(...))` and `RequestContextHolder` (`ScopedValue<RequestContext>`).
  - `..client`: Declarative `@HttpExchange` interfaces backed by `RestClient`, protected by injected Micrometer-bound `CircuitBreakerRegistry` and `BulkheadRegistry` (`SemaphoreBulkhead`).
  - `..domain`: JPA entities (`@Version` where applicable) and repositories. Stage outbound Kafka events via `TransactionalOutboxPublisher` (`Propagation.MANDATORY`)—never publish directly to Kafka inside `@Transactional` methods.

## 3. Offline Startup & Governance Registration
- Gate external socket/broker listeners (`RedisMessageListenerContainer`, `CqlSession`, ClickHouse HTTP sinks/queries) behind `@ConditionalOnProperty` (default `false`) so `@SpringBootTest` contexts start cleanly offline.
- Namespace service-specific Flyway directories and schema history tables if imported into multi-service test suites.
- Register every new `@RestController`, `@Service`, `@Component`, or contract `record`/`sealed interface` in [`ArielArchitectureGovernanceTest.java`](../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java).
