# Phase 2 Prompt — Implement Synchronous Fast-Path Microservices (<15ms P99)

```markdown
Act as `java-microservice-engineer` and activate the `scaffold-spring-service` and `run-and-maintain-tests` skills.

Task: Implement the 4 synchronous low-latency (<15ms P99) microservices in `services/`:
1. `services/ariel-edge-gateway` (`:8080`):
   - Spring Boot 4.1.2 WebMVC on Virtual Threads with atomic Redis Lua token-bucket rate limiting (`RedisTokenBucketRateLimiter`), `ScopedValue` header binding, and circuit-broken `@HttpExchange` routing.
2. `services/ariel-ingestion-service` (`:8081`):
   - Enforces strict `Idempotency-Key` deduplication via `RedisIdempotencyService`, protects risk calls with `SemaphoreBulkhead` + `CircuitBreaker`, and uses exhaustive Java 25 `switch` pattern matching over `sealed interface RiskDecision`.
3. `services/ariel-risk-engine` (`:8082`):
   - Uses Java 25 `StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(), cf -> cf.withTimeout(...))` to evaluate Redis velocity, Caffeine L1 tenant rules, and anomaly heuristics concurrently within a strict deadline.
4. `services/ariel-ledger-service` (`:8083`):
   - Updates `account_balances` (`@Version` optimistic locking), inserts immutable `ledger_entries` in PostgreSQL 17 (Flyway), and stages `OutboxEventEntity` atomically in the same ACID transaction.
5. Include offline-safe JUnit 5 + `@SpringBootTest` + `@AutoConfigureMockMvc` + `@MockitoBean` tests verifying idempotency replay, optimistic locking, deadline cancellation, and mandatory outbox propagation.
```
