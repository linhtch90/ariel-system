# Contributing to Project Ariel

Thank you for your interest in contributing to **Project Ariel**! Whether you are fixing a bug, improving documentation, tuning high-concurrency benchmarks, or adding a new microservice adapter, your contributions are welcome.

---

## Table of Contents
1. [Development Prerequisites](#1-development-prerequisites)
2. [Fork, Build & Verify in 60 Seconds](#2-fork-build--verify-in-60-seconds)
3. [Monorepo Architecture & Dependency Rules](#3-monorepo-architecture--dependency-rules)
4. [Java 25 & Spring Boot 4.1.2 Coding Standards](#4-java-25--spring-boot-412-coding-standards)
5. [Testing & Architectural Governance Requirements](#5-testing--architectural-governance-requirements)
6. [Updating PlantUML Architecture Diagrams](#6-updating-plantuml-architecture-diagrams)
7. [Pull Request Checklist](#7-pull-request-checklist)

---

## 1. Development Prerequisites

| Requirement | Version | Notes |
| :--- | :--- | :--- |
| **JDK** | **Java 25 LTS** (`OpenJDK / Temurin 25.0.3+`) | Required for Virtual Threads, `ScopedValue`, `StructuredTaskScope`, Stream `Gatherers`, and Generational ZGC. |
| **Build Tool** | **Gradle 9.5** (Included via `./gradlew`) | Always use `./gradlew` from the repository root so builds match CI (`gradle-9.5.0`). |
| **Docker Compose** | *Optional* (`Docker 24+`) | Unit, integration, governance, and benchmark suites run **100% standalone** without Docker. Docker Compose is only needed when testing against live PostgreSQL, Redis, Kafka, ClickHouse, ScyllaDB, Prometheus, and Grafana containers. |
| **PlantUML** | *Optional* (`1.2020+` + Graphviz) | Needed only if your PR modifies `.puml` diagrams in `docs/architecture/`. |

---

## 2. Fork, Build & Verify in 60 Seconds

```bash
# 1. Clone your fork
git clone git@github.com:<your-username>/ariel-system.git
cd ariel-system

# 2. Run the full 12-module build, test, governance & benchmark suite
./gradlew check

# 3. Run tests for a single module while iterating
./gradlew :services:ariel-risk-engine:test
```

---

## 3. Monorepo Architecture & Dependency Rules

Project Ariel is a **12-module Gradle Groovy monorepo** with strict one-way dependency boundaries:

```text
buildSrc (Conventions) ──► libs/* (Shared Starters) ──► services/* (7 Microservices) ──► tests/* (Benchmarks & Governance)
```

- **`libs/*` must NEVER depend on `services/*`**.
- **No microservice may import another microservice's JAR**. Cross-service payloads belong exclusively in `libs:ariel-common-domain` as immutable Java 25 `record` or `sealed interface` types.
- **Centralized Dependency Versions**: Add or update dependency versions exclusively in [`gradle/libs.versions.toml`](gradle/libs.versions.toml)—never hardcode version strings inside subproject `build.gradle` files.

---

## 4. Java 25 & Spring Boot 4.1.2 Coding Standards

All code contributions are verified automatically by [`ArielArchitectureGovernanceTest.java`](tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java):

1. **Constructor Injection Only**: Never use `@Autowired` field injection. Declare dependencies as `private final` fields injected via constructor.
2. **Java 25 Concurrency**:
   - Prefer **Virtual Threads** (`spring.threads.virtual.enabled=true`) with clean imperative code over reactive `Mono`/`Flux` chains.
   - Use **`ScopedValue<RequestContext>`** ([`RequestContextHolder`](libs/ariel-common-domain/src/main/java/io/ariel/common/context/RequestContextHolder.java)) instead of `ThreadLocal`.
   - Use **`StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow(), cf -> cf.withTimeout(...))`** for parallel fan-out workflows.
   - Use **`Stream.gather(Gatherers.windowFixed(...))`** for stream and staging micro-batching.
3. **Immutable Domain Modeling**:
   - Model DTOs, commands, events, and configuration properties as Java 25 `record` types or `sealed interface` hierarchies.
   - Use exhaustive `switch` expressions with record pattern deconstruction and unnamed variables (`_`)—avoid catch-all `default:` branches on sealed types.
4. **Error Handling & Layering**:
   - Place all `@RestController` classes in a `..web` package and never inject Spring Data `Repository` interfaces directly into controllers.
   - Surface domain and resilience errors via `ArielBusinessException` so `GlobalProblemDetailExceptionHandler` formats **RFC 9457 `ProblemDetail`** JSON responses consistently.

---

## 5. Testing & Architectural Governance Requirements

Every feature or bug fix should include appropriate automated tests (see **[Guide 06 — Complete Testing Guide](docs/developer-guide/06-performance-load-and-chaos-testing.md)**):

- **Offline Determinism**: `@SpringBootTest` tests must pass whether local Docker containers (`localhost:5432`, `:6379`, `:9092`, `:8123`, `:9042`) are running or stopped. Use unique per-test `UUID` keys for idempotency/tenant state and `@MockitoBean` for external brokers when testing slice behavior.
- **Register New Core Classes**: When adding a new `@RestController`, `@Service`, `@Component`, or domain `record`/`sealed interface`, add it to the verification lists in [`ArielArchitectureGovernanceTest.java`](tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java).

---

## 6. Updating PlantUML Architecture Diagrams

If your change alters service boundaries, request flows, caching tiers, or autoscaling topologies:

1. Update the corresponding `.puml` source file(s) in [`docs/architecture/`](docs/architecture/).
   - Avoid `!theme` directives for PlantUML `1.2020+` compatibility.
   - Use `""...""` instead of backticks for monospace text inside PlantUML labels.
   - Maintain left-to-right node alignment between adjacent tiers to avoid crossing arrows.
2. Re-render both `.svg` and `.png` outputs and commit them alongside the `.puml` source:
   ```bash
   plantuml -DPLANTUML_LIMIT_SIZE=8192 -tsvg docs/architecture/*.puml
   plantuml -DPLANTUML_LIMIT_SIZE=8192 -tpng docs/architecture/*.puml
   ```

---

## 7. Pull Request Checklist

Before opening a Pull Request against `main`:

- [ ] `./gradlew check --no-daemon` passes locally across all 12 modules with zero failures.
- [ ] New domain contracts, services, and controllers are registered in `ArielArchitectureGovernanceTest`.
- [ ] Any modified `.puml` diagrams have freshly rendered `.svg` and `.png` files committed.
- [ ] Relevant developer guides in [`docs/`](docs/) and [`CHANGELOG.md`](CHANGELOG.md) are updated.
