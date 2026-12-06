# GitHub Copilot Repository Instructions — Project Ariel

Project Ariel maintains its authoritative engineering rules, architectural invariants, and procedural AI skills in [`AGENTS.md`](../AGENTS.md) and [`.agents/`](../.agents/). Always follow those specifications when generating or reviewing code:

1. **Root Constitution & Directory Rules**:
   - Root architecture & SLOs (`<15ms P99`, `RPO=0`): [`AGENTS.md`](../AGENTS.md)
   - Verified Java 25, Spring Boot 4.1.2, Jackson 3, Spring Batch 6.0.6 & Gradle 9.5 Groovy APIs: [`.agents/rules/java25-springboot4-standards.md`](../.agents/rules/java25-springboot4-standards.md)
   - Microservice & test directory guardrails: [`services/AGENTS.md`](../services/AGENTS.md) • [`tests/AGENTS.md`](../tests/AGENTS.md)
2. **Core Non-Negotiables**:
   - **Java 25 LTS** (`--enable-preview`, `-XX:+UseZGC` without removed `-XX:+ZGenerational`): Use Virtual Threads, `StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(), cf -> cf.withTimeout(...))`, `ScopedValue<RequestContext>`, `Stream.gather(Gatherers.windowFixed(...))`, `record` DTOs, and `sealed interface` hierarchies.
   - **Spring Boot 4.1.2 & Spring Batch 6.0.6**: Use Jackson 3 (`tools.jackson.databind.json.JsonMapper`, `JsonNode.asString(...)`), `@MockitoBean`, relocated `@AutoConfigureMockMvc`, RFC 9457 `ProblemDetail`, and `org.springframework.batch.infrastructure.*`.
   - **Governance & Verification**: Zero `@Autowired` field injection, zero cross-service JAR imports, `Propagation.MANDATORY` Transactional Outbox (`FOR UPDATE SKIP LOCKED`), unique `UUID` test keys, and registration in [`ArielArchitectureGovernanceTest.java`](../tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java).
3. **Procedural Skills & Automation Scripts**:
   - [`scaffold-spring-service`](../.agents/skills/scaffold-spring-service/SKILL.md) • [`implement-caching-messaging`](../.agents/skills/implement-caching-messaging/SKILL.md) • [`resilience-and-scaling-audit`](../.agents/skills/resilience-and-scaling-audit/SKILL.md) • [`plantuml-architecture-sync`](../.agents/skills/plantuml-architecture-sync/SKILL.md) • [`run-and-maintain-tests`](../.agents/skills/run-and-maintain-tests/SKILL.md)
