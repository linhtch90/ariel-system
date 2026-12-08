---
title: "Agentic Engineering in Production: Building an AI-Native Java 25 Monorepo with AGENTS.md, Skills & Hooks"
published: false
description: "Stop AI hallucinations in Java 25 & Spring Boot 4 monorepos using hierarchical AGENTS.md, skills, Python hooks, and reflection governance."
tags: java, springboot, ai, architecture
series: "23k RPS Fintech Engine on Java 25 & Spring Boot 4"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

Open a brand-new **Java 25 LTS**, **Spring Boot 4.1.2**, **Spring Batch 6.0.6**, and **Gradle 9.5** repository, ask an unguided AI coding agent to add a microservice, and watch five things explode within thirty seconds:

1. It writes `new StructuredTaskScope.ShutdownOnFailure()`—a Java 21 preview constructor **removed in JEP 505 (Java 25)**.
2. It imports Jackson 2 (`com.fasterxml.jackson.databind.ObjectMapper`) instead of Spring Boot 4's **Jackson 3** (`tools.jackson.databind.json.JsonMapper`) and calls deprecated `JsonNode.asText(default)` instead of `asString(default)`.
3. It annotates tests with `@MockBean` instead of relocated `@MockitoBean` (`org.springframework.test.context.bean.override.mockito.MockitoBean`).
4. It passes `-XX:+UseZGC -XX:+ZGenerational` to the JVM—crashing on startup because `-XX:+ZGenerational` was **removed in JDK 24/25** (Generational ZGC is now the default).
5. It adds ArchUnit `1.4.0` to enforce hexagonal boundaries—and its shaded ASM bytecode parser immediately dies on **Java 25 classfile major version `69.0` (`65535` preview)**.

Pre-training cutoffs always lag behind bleeding-edge enterprise stacks. In [**Project Ariel**](https://github.com/linhtch90/ariel-system), we solved this permanently across all **12 Gradle modules** (`4` shared starters, `7` microservices, and `1` load/chaos/governance suite) by treating **Agentic Context & Lifecycle Governance** as version-controlled production code:

| Agentic Layer | Repository Assets | What It Enforces |
| :--- | :--- | :--- |
| **1. Hierarchical Constitution** | [`AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/AGENTS.md), [`services/AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/services/AGENTS.md), [`tests/AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/tests/AGENTS.md) | Root SLOs (`<15ms P99`, `RPO=0`), port registry (`:8080`–`:8086`), offline test determinism |
| **2. `always_on` Standards + Bridges** | [`.agents/rules/java25-springboot4-standards.md`](https://github.com/linhtch90/ariel-system/blob/main/.agents/rules/java25-springboot4-standards.md), [`CLAUDE.md`](https://github.com/linhtch90/ariel-system/blob/main/CLAUDE.md), [`copilot-instructions.md`](https://github.com/linhtch90/ariel-system/blob/main/.github/copilot-instructions.md) | Exact JEP 505, Jackson 3, Spring Batch 6 `infrastructure.*` & Gradle 9.5 APIs across all AI tools |
| **3. Progressive Skills & Personas** | [`.agents/skills/*/SKILL.md`](https://github.com/linhtch90/ariel-system/tree/main/.agents/skills) + [`.agents/agents/*.md`](https://github.com/linhtch90/ariel-system/tree/main/.agents/agents) | On-demand procedural runbooks, executable bash generators, bounded subagent write scopes |
| **4. Deterministic Hooks & Reflection** | [`.agents/hooks.json`](https://github.com/linhtch90/ariel-system/blob/main/.agents/hooks.json) + [`ArielArchitectureGovernanceTest`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java) | Hard `PreToolUse`/`Stop` Python gates + native Java 25 `isRecord()`/`isSealed()` verification |

{% github linhtch90/ariel-system %}

![Project Ariel 6-Tier System Architecture Governed as an AI-Native Monorepo](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png)

---

## 1. Hierarchical `AGENTS.md`, `always_on` Rules & Cross-Tool Bridges

Dumping a 3,000-line prompt into one giant markdown file pollutes the context window and dilutes attention. Instead, Project Ariel scopes instructions hierarchically:

- **Root [`AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/AGENTS.md)**: Defines the global architecture, verified SLOs, and repository map.
- **Directory-Scoped [`services/AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/services/AGENTS.md) & [`tests/AGENTS.md`](https://github.com/linhtch90/ariel-system/blob/main/tests/AGENTS.md)**: Loaded when an agent works inside `services/*` or `tests/*`—enforcing zero cross-service JAR imports, `..web` / `..service` / `..client` / `..domain` layering, and `UUID.randomUUID()` per-run test keys so local 24-hour Redis TTL entries never cause false `200 OK` replays.
- **`always_on` API Guardrails ([`.agents/rules/java25-springboot4-standards.md`](https://github.com/linhtch90/ariel-system/blob/main/.agents/rules/java25-springboot4-standards.md))**: Pinned via `trigger: always_on` frontmatter so every agent invocation sees exact post-cutoff Java 25, Jackson 3, Spring Framework 7 (`HttpHeaders.set(...)` instead of removed `MultiValueMap.addIfAbsent`), and Spring Batch 6 (`org.springframework.batch.infrastructure.*`) contracts:

```markdown
---
trigger: always_on
description: Verified Java 25, Spring Boot 4.1.2, Spring Batch 6.0.6, Jackson 3, and Gradle 9.5 Groovy engineering standards and pitfalls for Project Ariel.
---
- **Structured Concurrency (`StructuredTaskScope` — JEP 505 in Java 25)**:
  - **DO NOT** use the removed Java 21 constructor `new StructuredTaskScope.ShutdownOnFailure()`.
  - **ALWAYS** use `StructuredTaskScope.open(Joiner, configFunction)`.
- **Jackson 3 (`tools.jackson.databind`)**:
  - On `tools.jackson.databind.JsonNode`, `asText(String)` is deprecated—always use **`asString(defaultValue)`**.
```

To avoid copy-pasting rules across Google Antigravity, Claude Code, and GitHub Copilot, [`CLAUDE.md`](https://github.com/linhtch90/ariel-system/blob/main/CLAUDE.md) (alongside [`.github/copilot-instructions.md`](https://github.com/linhtch90/ariel-system/blob/main/.github/copilot-instructions.md)) uses native `@` imports to point straight at the canonical source of truth:

```markdown
# CLAUDE.md — Project Ariel AI Agent Entrypoint

This file bridges Claude Code to Project Ariel's canonical AI customization system without duplicating instructions.

@AGENTS.md
@.agents/rules/java25-springboot4-standards.md
```

---

## 2. Progressive Disclosure: `.agents/skills/` + Bounded Subagents

An agent fixing a Redis Lua script doesn't need PlantUML layout rules in its prompt. Using **progressive disclosure**, each skill under [`.agents/skills/`](https://github.com/linhtch90/ariel-system/tree/main/.agents/skills) exposes only a 3-line YAML `name`/`description` header until a task matches—and pairs Markdown instructions with **deterministic shell scripts**:

- [`scaffold-spring-service`](https://github.com/linhtch90/ariel-system/blob/main/.agents/skills/scaffold-spring-service/SKILL.md) + `scripts/scaffold-service.sh`: Generates a complete `ariel-*` microservice (`port >= 8087`, `id 'ariel.spring-boot-service'`, Virtual Thread `application.yml`, and offline-safe `@SpringBootTest`) in one command, supporting `--dry-run`.
- [`implement-caching-messaging`](https://github.com/linhtch90/ariel-system/blob/main/.agents/skills/implement-caching-messaging/SKILL.md): Runbook for `TwoTierNearCache`, `FOR UPDATE SKIP LOCKED` Outbox, ClickHouse `JSONEachRow`, and ScyllaDB `UNLOGGED BATCH` sinks.
- [`plantuml-architecture-sync`](https://github.com/linhtch90/ariel-system/blob/main/.agents/skills/plantuml-architecture-sync/SKILL.md) + `scripts/render-diagrams.sh`: Lints `.puml` sources and renders crisp `.svg`/`.png` diagrams with `-DPLANTUML_LIMIT_SIZE=8192`.
- [`resilience-and-scaling-audit`](https://github.com/linhtch90/ariel-system/blob/main/.agents/skills/resilience-and-scaling-audit/SKILL.md) & [`run-and-maintain-tests`](https://github.com/linhtch90/ariel-system/blob/main/.agents/skills/run-and-maintain-tests/SKILL.md): Execute chaos benchmarks and AI/architecture governance checks.

For multi-agent delegation, [`.agents/agents/`](https://github.com/linhtch90/ariel-system/tree/main/.agents/agents) defines **4 specialized personas** ([`cloud-architect.md`](https://github.com/linhtch90/ariel-system/blob/main/.agents/agents/cloud-architect.md), [`java-microservice-engineer.md`](https://github.com/linhtch90/ariel-system/blob/main/.agents/agents/java-microservice-engineer.md), [`data-streaming-specialist.md`](https://github.com/linhtch90/ariel-system/blob/main/.agents/agents/data-streaming-specialist.md), and [`sre-resilience-auditor.md`](https://github.com/linhtch90/ariel-system/blob/main/.agents/agents/sre-resilience-auditor.md)). Each persona declares bounded tool permissions (`enable_subagent_tools: false` to prevent runaway recursive spawning), explicit directory write-scopes, and mandatory Gradle exit gates:

```markdown
---
name: java-microservice-engineer
role: Staff Java 25, Spring Boot 4.1.2 & Spring Batch 6 Engineer
description: Implements high-performance microservices using Java 25 (Virtual Threads, Structured Concurrency, Scoped Values, Records) and Spring Boot 4.1.2 with Gradle Groovy.
enable_write_tools: true
enable_mcp_tools: true
enable_subagent_tools: false
---
## Tool Scope & Output Contract
- **Primary Write Scope**: `buildSrc/**`, `gradle/libs.versions.toml`, `libs/**`, `services/**`, and `tests/**`.
- **Mandatory Verification**: Run `./gradlew :<affected-module>:check :tests:ariel-load-and-chaos-tests:test --tests "*ArielArchitectureGovernanceTest"`.
```

---

## 3. Prompts Are Advisory; Lifecycle Hooks Are Law

Even the clearest markdown rule can be overlooked mid-turn. That is why [`.agents/hooks.json`](https://github.com/linhtch90/ariel-system/blob/main/.agents/hooks.json) wires deterministic Python interceptors into `PreToolUse` and `Stop`:

```json
{
  "ariel-command-guard": {
    "enabled": true,
    "PreToolUse": [
      {
        "matcher": "run_command",
        "hooks": [{ "type": "command", "command": "python3 ./hooks/pre-tool-guard.py", "timeout": 5 }]
      }
    ]
  },
  "ariel-plantuml-sync-gate": {
    "enabled": true,
    "Stop": [
      { "type": "command", "command": "python3 ./hooks/stop-diagram-sync-check.py", "timeout": 5 }
    ]
  }
}
```

Before *any* shell command runs, [`pre-tool-guard.py`](https://github.com/linhtch90/ariel-system/blob/main/.agents/hooks/pre-tool-guard.py) inspects `toolCall.args.CommandLine` and blocks known footguns with actionable remediation feedback:

```python
if "-XX:+ZGenerational" in cmd or "-XX:-ZGenerational" in cmd:
    print(json.dumps({
        "decision": "deny",
        "reason": (
            "JDK 25 enables Generational ZGC by default via '-XX:+UseZGC'; "
            "the legacy '-XX:+ZGenerational' flag was removed in JDK 24/25 and causes JVM startup failure."
        ),
    }))
    return
```

And at turn completion, [`stop-diagram-sync-check.py`](https://github.com/linhtch90/ariel-system/blob/main/.agents/hooks/stop-diagram-sync-check.py) checks `git status --porcelain -- docs/architecture/` to guarantee modified `.puml` sources never ship with stale `.svg` or `.png` renders—while checking `continuationActive` first so a `Stop` hook can never trigger an infinite loop:

```python
if payload.get("continuationActive") or payload.get("terminationReason") != "NO_TOOL_CALL":
    print(json.dumps({"decision": "stop"}))
    return

# ... inspects git status & compares .puml mtime against .svg and .png ...
if stale:
    print(json.dumps({
        "decision": "continue",
        "reason": (
            f"Modified PlantUML file(s) [{names}] in docs/architecture/ have missing or stale .svg/.png renders. "
            "Run '.agents/skills/plantuml-architecture-sync/scripts/render-diagrams.sh' before completing the turn."
        ),
    }))
```

---

## 4. Classfile `69.0` & Pure Java 25 Reflection Governance

> **Production War Story:** When we bumped our Gradle toolchain to **OpenJDK 25 (`--enable-preview`)**, `javac` emitted bytecode major version `69` (`69.65535`). Instantly, our architecture test suite powered by `archunit:1.4.0` crashed with `IllegalArgumentException: Unsupported class file major version 69` inside its shaded ASM scanner. Rather than holding back Java 25 or waiting on third-party bytecode forks, we realized **Java 25's native reflection API (`Class.isRecord()`, `Class.isSealed()`, `Field.isAnnotationPresent(...)`)**—and `java.lang.classfile.ClassFile` (JEP 484)—can enforce every architectural rule in `<50ms` with zero external dependencies!

Here is [`ArielArchitectureGovernanceTest.java`](https://github.com/linhtch90/ariel-system/blob/main/tests/ariel-load-and-chaos-tests/src/test/java/io/ariel/chaos/ArielArchitectureGovernanceTest.java) guarding all 12 modules on every `./gradlew check`:

```java
@Test
void noProductionComponentsUseAutowiredFieldInjection() {
    for (Class<?> component : PRODUCTION_COMPONENTS) {
        for (Field field : component.getDeclaredFields()) {
            assertThat(field.isAnnotationPresent(Autowired.class))
                    .as("Class %s field %s must not use @Autowired field injection",
                            component.getSimpleName(), field.getName())
                    .isFalse();
        }
    }
}

@Test
void allCommonDomainContractsAreJava25RecordsOrSealedInterfaces() {
    for (Class<?> contract : DOMAIN_CONTRACTS) {
        boolean isRecordOrSealed = contract.isRecord() || contract.isSealed();
        assertThat(isRecordOrSealed)
                .as("Domain contract %s must be a Java 25 record or sealed interface", contract.getName())
                .isTrue();
    }
}

@Test
void allWebControllersResideInWebPackageAndNeverInjectRepositoriesDirectly() {
    for (Class<?> controller : WEB_CONTROLLERS) {
        assertThat(controller.isAnnotationPresent(RestController.class)).isTrue();
        assertThat(controller.getPackageName()).endsWith(".web");
        for (Field field : controller.getDeclaredFields()) {
            assertThat(Repository.class.isAssignableFrom(field.getType())).isFalse();
        }
    }
}
```

If an agent (or human!) sneaks `@Autowired` onto a field, injects a `JpaRepository` into a `@RestController`, or replaces an immutable `record` with a mutable POJO, the build fails immediately with a pinpoint assertion message.

---

## Run It Yourself

Audit every AI rule, skill frontmatter, subagent definition, relative Markdown link, and Java 25 architectural invariant in one shot:

```bash
# 1. Validate all AI customization files (YAML frontmatter, hooks.json & 80+ relative links) + run Java 25 governance:
.agents/skills/run-and-maintain-tests/scripts/verify-ai-and-arch.sh --with-gradle

# 2. Dry-run the microservice scaffolder skill to preview generating an 8th service on port 8087:
.agents/skills/scaffold-spring-service/scripts/scaffold-service.sh \
  --dry-run ariel-notification-service 8087 notification

# 3. Run the complete 12-module unit, integration, batch, load, chaos & governance suite:
./gradlew check
```

---

## Series Navigation & Companion Reading

Thank you for reading all 6 parts of **23k RPS Fintech Engine on Java 25 & Spring Boot 4**! If this series helped you navigate Virtual Threads, JEP 505 Structured Concurrency, Spring Batch 6, Resilience4j Chaos testing, or Agentic Governance, drop a star on [**`linhtch90/ariel-system`**](https://github.com/linhtch90/ariel-system).

- **🗺️ Master Roadmap (All 30 Articles)**: [`00-editorial-roadmap.md`](../00-editorial-roadmap.md)
- **🔬 Continue to Series 4 (Performance Engineering Lab)**: [`part-01-coordinated-omission-open-loop-and-microbenchmarks.md`](../series-4-performance-engineering-lab/part-01-coordinated-omission-open-loop-and-microbenchmarks.md) — *Benchmarking Without Lying to Yourself: Coordinated Omission, Open-Loop k6 & HdrHistogram P99.99*
- **⬅️ Previous (Series 3, Part 5)**: [`part-05-chaos-engineering-flash-sales-and-resilience4j.md`](./part-05-chaos-engineering-flash-sales-and-resilience4j.md) — *Surviving a 100x Flash Sale & Total Redis Blackout with Java 25 & Resilience4j*
- **🔄 Restart Series 3 (Part 1)**: [`part-01-farewell-reactive-23k-rps-java25.md`](./part-01-farewell-reactive-23k-rps-java25.md) — *Farewell Reactive Boilerplate: Hitting 23,500 RPS & 13.6ms P99 with Java 25 & Spring Boot 4.1*
- **🔗 Companion Deep-Dives**:
  - **Series 2, Part 1**: [`part-01-bounded-contexts-and-monorepo-governance.md`](../series-2-cloud-native-blueprint/part-01-bounded-contexts-and-monorepo-governance.md)
  - **Series 2, Part 5**: [`part-05-five-layer-zero-docker-testing-pyramid.md`](../series-2-cloud-native-blueprint/part-05-five-layer-zero-docker-testing-pyramid.md)
