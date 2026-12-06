---
title: "The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 & AppCDS Docker"
published: false
description: "How Gradle 9.5 buildSrc, 4 auto-configured Spring Boot 4.1.2 starters, Java 25 ZGC, and AppCDS Docker power a 23.5k RPS fintech platform."
tags: architecture, java, docker, devops
series: "Anatomy of a Modern Fintech Stack"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

Most microservice repositories rot from the build file outward. Six months after launch, Service A runs Java 21 with ParallelGC, Service B copy-pasted an outdated `RestTemplate` interceptor that drops correlation headers, and scaling out during a payment spike stalls for 18 seconds while containers cold-JIT 14,000 classes.

When we engineered **Project Ariel**—an open-source, ultra-low-latency (`<15ms P99`, `23,500+ RPS`) financial transaction, risk, batch settlement, and telemetry platform—we treated the **build, dependency graph, inter-service HTTP wiring, and container runtime** as a single unified system.

{% github linhtch90/ariel-system %}

Welcome to **Part 1** of *Anatomy of a Modern Fintech Stack*, a 5-part Staff-Engineer tour inspecting every connection, protocol, schema, and trade-off inside Project Ariel.

### At-a-Glance: The Build & Runtime Connection Matrix

| Layer | Artifact in Repo | Connects To | Responsibility & Runtime Contract |
| :--- | :--- | :--- | :--- |
| **Version Catalog** | [`gradle/libs.versions.toml`](https://github.com/linhtch90/ariel-system/blob/main/gradle/libs.versions.toml) | `buildSrc` & 12 modules | Pins Spring Boot `4.1.2`, Resilience4j `2.3.0`, Caffeine `3.2.0` |
| **Convention Plugins** | [`buildSrc/.../ariel.java25-conventions.gradle`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.java25-conventions.gradle) | `libs/*` & `services/*` | Enforces JDK 25 toolchain, `--enable-preview`, `-XX:+UseZGC` |
| **4 Internal Starters** | `libs/ariel-*-starter` | All 7 microservices | Auto-wires `ScopedValue` headers, RFC 9457 errors, L1/L2 cache, Outbox |
| **7 Microservices** | `services/ariel-*` (`:8080`–`:8086`) | `@HttpExchange` / Kafka | Stateless Virtual Thread compute with Jackson 3 (`tools.jackson`) |
| **Container Runtime** | [`deploy/docker/Dockerfile.java25-cds`](https://github.com/linhtch90/ariel-system/blob/main/deploy/docker/Dockerfile.java25-cds) | K8s HPA & KEDA | Layered Spring Boot JAR + `application.jsa` AppCDS (`<2s` cold boot) |
| **CI Gatekeeper** | [`.github/workflows/ci.yml`](https://github.com/linhtch90/ariel-system/blob/main/.github/workflows/ci.yml) | Every PR on `main` | Node 24-native Actions running 12-module tests + VT chaos benchmarks |

![Project Ariel System Architecture](https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png)

---

## Why These Tools (And Not the Alternatives)

1. **Gradle 9.5 `buildSrc` Convention Plugins over Maven Parent POMs**: Maven XML inheritance forces rigid single-parent hierarchies. With Gradle 9.5 Groovy convention plugins (`ariel.java25-conventions` and `ariel.spring-boot-service`) backed by [`gradle/libs.versions.toml`](https://github.com/linhtch90/ariel-system/blob/main/gradle/libs.versions.toml), every service build file shrinks to ~15 declarative lines while compile, test, and `bootRun` JVM flags stay 100% identical across laptops and CI.
2. **Java 25 LTS + Virtual Threads + Generational ZGC over Reactive WebFlux or Go**: Reactive pipelines (`Mono`/`Flux`) fracture stack traces and infect domain logic with framework types. Java 25 Virtual Threads (`spring.threads.virtual.enabled=true`), JEP 505 `StructuredTaskScope`, and Generational ZGC (`-XX:+UseZGC`) deliver `23,500+ RPS` with sub-millisecond GC pauses in clean, imperative code.
3. **Spring Boot 4.1.2 `@HttpExchange` over gRPC or OpenFeign**: Spring Framework 7's declarative `@HttpExchange` over Virtual-Thread-backed `RestClient` and Jackson 3 (`tools.jackson.databind.json.JsonMapper`) eliminates Feign's third-party release lag and gRPC's protobuf codegen overhead on internal JSON fast paths.
4. **Java 25 AppCDS (`Dockerfile.java25-cds`) over GraalVM Native Image**: GraalVM sacrifices runtime bytecode generation, reflection flexibility, and ZGC's peak throughput tuning. Layered JAR extraction paired with Application Class-Data Sharing (`-XX:SharedArchiveFile=application.jsa`) gives us `<2s` pod startups during Kubernetes HPA bursts while keeping the full HotSpot JIT and Generational ZGC intact.

---

## Deep Wiring 1: Zero-Drift Monorepo Governance (`libs.versions.toml` -> `buildSrc`)

In [`settings.gradle`](https://github.com/linhtch90/ariel-system/blob/main/settings.gradle), Project Ariel organizes 12 cohesive modules into three strict tiers—4 shared libraries/starters, 7 deployable microservices, and 1 system-wide load/chaos/governance suite:

```text
gradle/libs.versions.toml (Single Source of Versions: Spring Boot 4.1.2, Caffeine 3.2.0, Resilience4j 2.3.0)
        │
        ▼
buildSrc/src/main/groovy/
  ├── ariel.java25-conventions.gradle  ──► Applied to libs/* (Java 25 Toolchain, --enable-preview, -XX:+UseZGC)
  └── ariel.spring-boot-service.gradle ──► Applied to services/* (WebMVC, Actuator, OTel, Prometheus)
        │
        ├──► libs/ (common-domain, observability-starter, cache-starter, outbox-starter)
        ├──► services/ (edge-gateway, ingestion, risk-engine, ledger, stream, query, batch)
        └──► tests/ (ariel-load-and-chaos-tests)
```

Every library and service inherits [`ariel.java25-conventions.gradle`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.java25-conventions.gradle), guaranteeing that no module can accidentally compile without parameter metadata, run tests without JEP 505 preview concurrency, or omit Generational ZGC:

```groovy
plugins {
    id 'java-library'
    id 'io.spring.dependency-management'
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

dependencyManagement {
    imports {
        mavenBom 'org.springframework.boot:spring-boot-dependencies:4.1.2'
    }
}

dependencies {
    testRuntimeOnly 'org.junit.platform:junit-platform-launcher'
}

tasks.withType(JavaCompile).configureEach {
    options.encoding = 'UTF-8'
    options.compilerArgs.addAll(['-parameters', '--enable-preview'])
}

tasks.withType(Test).configureEach {
    useJUnitPlatform()
    jvmArgs('--enable-preview', '-XX:+UseZGC')
}
```

Microservices then apply [`ariel.spring-boot-service.gradle`](https://github.com/linhtch90/ariel-system/blob/main/buildSrc/src/main/groovy/ariel.spring-boot-service.gradle), which layers Spring Boot 4.1.2's modularized starters (`spring-boot-starter-webmvc`, `spring-boot-starter-opentelemetry`, `micrometer-registry-prometheus`, and `spring-boot-starter-webmvc-test`) and wires `bootRun` with `--enable-preview` and `-XX:+UseZGC`.

---

## Deep Wiring 2: Context-Aware `@HttpExchange` & `ScopedValue` Propagation

How does a payment submitted at `ariel-edge-gateway` (`:8080`) traverse `ariel-ingestion-service` (`:8081`), `ariel-risk-engine` (`:8082`), and `ariel-ledger-service` (`:8083`) without losing `X-Correlation-Id`, `X-Tenant-Id`, or `Idempotency-Key` across Virtual Threads?

Instead of `ThreadLocal` (which leaks memory or triggers expensive copying across millions of ephemeral virtual threads), `libs/ariel-common-domain` binds an immutable `RequestContext` to a Java 25 `ScopedValue`. Then [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java) registers a single `ClientHttpRequestInitializer` bean that automatically enriches every outbound `RestClient` builder in the Spring context:

```java
/**
 * Automatically propagates ScopedValue correlation, tenant, and idempotency headers
 * to all outgoing RestClient / @HttpExchange requests.
 */
@Bean
public ClientHttpRequestInitializer arielContextPropagationInitializer() {
    return request -> {
        var ctx = RequestContextHolder.current();
        request.getHeaders().set(RequestContextHolder.HEADER_CORRELATION_ID, ctx.correlationId());
        request.getHeaders().set(RequestContextHolder.HEADER_TENANT_ID, ctx.tenantId());
        request.getHeaders().set(RequestContextHolder.HEADER_IDEMPOTENCY_KEY, ctx.idempotencyKey());
    };
}
```

Notice `request.getHeaders().set(...)`: in **Spring Framework 7** (backing Spring Boot 4.1.2), `HttpHeaders` no longer extends `MultiValueMap`, removing legacy `addIfAbsent` calls in favor of cleaner header semantics. Downstream callers like [`FastPathClientsConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/client/FastPathClientsConfig.java) stay pure, type-safe Java interfaces:

```java
@Configuration
public class FastPathClientsConfig {

    @HttpExchange
    public interface RiskEngineClient {
        @PostExchange("/api/v1/risk/evaluate")
        RiskDecision evaluate(@RequestBody RiskEvaluationRequest request);
    }

    @HttpExchange
    public interface LedgerServiceClient {
        @PostExchange("/api/v1/ledger/entries")
        LedgerEntryDto recordTransaction(@RequestBody LedgerEntryDto command);
    }

    @Bean
    public RiskEngineClient riskEngineClient(
            RestClient.Builder restClientBuilder,
            @Value("${ariel.services.risk-url:http://localhost:8082}") String riskUrl
    ) {
        RestClient client = restClientBuilder.baseUrl(riskUrl).build();
        return HttpServiceProxyFactory.builderFor(RestClientAdapter.create(client))
                .build()
                .createClient(RiskEngineClient.class);
    }
}
```

---

## Deep Wiring 3: Sub-2-Second Cold Starts with Layered JARs, AppCDS & CI

When Kubernetes HPA scales `ariel-ingestion-service` from 3 to 100 pods during a flash sale, waiting 15 seconds for classpath scanning and classfile verification burns our latency budget. In [`deploy/docker/Dockerfile.java25-cds`](https://github.com/linhtch90/ariel-system/blob/main/deploy/docker/Dockerfile.java25-cds), we combine Spring Boot 4's `-Djarmode=tools` layer extraction with a build-time **AppCDS (`application.jsa`) training run**:

```dockerfile
FROM eclipse-temurin:25-jre-noble AS builder
WORKDIR /extract
ARG JAR_FILE
COPY ${JAR_FILE} application.jar
RUN java -Djarmode=tools -jar application.jar extract --layers --launcher --destination extracted

FROM eclipse-temurin:25-jre-noble AS runtime
WORKDIR /app
RUN groupadd -r ariel && useradd -r -g ariel -u 10001 ariel

COPY --from=builder /extract/extracted/dependencies/ ./
COPY --from=builder /extract/extracted/spring-boot-loader/ ./
COPY --from=builder /extract/extracted/snapshot-dependencies/ ./
COPY --from=builder /extract/extracted/application/ ./

# Generate Application Class-Data Sharing (AppCDS) archive for <2s cold pod startup during HPA/KEDA scale-out
RUN java --enable-preview \
    -XX:ArchiveClassesAtExit=application.jsa \
    -Dspring.context.exit=onRefresh \
    -Dspring.main.web-application-type=none \
    -Dspring.flyway.enabled=false \
    -Dspring.batch.job.enabled=false \
    -Dmanagement.otlp.metrics.export.enabled=false \
    org.springframework.boot.loader.launch.JarLauncher || true

RUN chown -R ariel:ariel /app
USER ariel
ENV JAVA_TOOL_OPTIONS="--enable-preview -XX:+UseZGC -XX:MaxRAMPercentage=75.0 -XX:SharedArchiveFile=application.jsa"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
```

Every commit is then verified by [`.github/workflows/ci.yml`](https://github.com/linhtch90/ariel-system/blob/main/.github/workflows/ci.yml) using Node 24-native GitHub Actions (`actions/checkout@v6`, `actions/setup-java@v5`, `gradle/actions/setup-gradle@v6`, `actions/upload-artifact@v6`) executing `./gradlew check --no-daemon` across all 12 modules in a single pass.

> **Production War Story: Three Subtle Traps on JDK 25 & Gradle 9.5**
> While bootstrapping this pipeline, three sharp edges bit us immediately:
> 1. **`-XX:+ZGenerational` is dead in JDK 25**: Many production Dockerfiles copied from Java 21 pass `-XX:+UseZGC -XX:+ZGenerational`. JDK 24/25 made Generational ZGC the sole mode and **removed** the `-XX:+ZGenerational` flag—passing it aborts JVM startup immediately! Pass only `-XX:+UseZGC`.
> 2. **`.gitignore` ordering broke CI**: If `*.jar` appears *after* `!gradle/wrapper/gradle-wrapper.jar` in [`.gitignore`](https://github.com/linhtch90/ariel-system/blob/main/.gitignore), Git ignores the wrapper JAR and `./gradlew` fails on fresh CI runners. Always place `!gradle/wrapper/gradle-wrapper.jar` *below* `*.jar`.
> 3. **Gradle 9.5 JUnit Launcher**: Gradle 9.5 decoupled the test runner runtime, requiring explicit `testRuntimeOnly 'org.junit.platform:junit-platform-launcher'` in `ariel.java25-conventions.gradle`.

---

## Verify & Run It Yourself

Clone the repository and verify all 12 modules—including architectural governance and Virtual Thread benchmarks—with **zero Docker containers required**, then build an AppCDS image:

```bash
# 1. Run full 12-module compilation, unit/integration tests & architecture governance
./gradlew check --no-daemon

# 2. Package the Ingestion Service layered JAR & build the Java 25 AppCDS container
./gradlew :services:ariel-ingestion-service:bootJar
docker build -f deploy/docker/Dockerfile.java25-cds \
  --build-arg JAR_FILE=services/ariel-ingestion-service/build/libs/ariel-ingestion-service-1.0.0-SNAPSHOT.jar \
  -t ghcr.io/linhtch90/ariel-ingestion-service:1.0.0 .
```

---

## Series Navigation & Companion Reading

- **Next in Series 1**: [Part 2 — The Sub-Millisecond Memory Layer: How Caffeine (L1) and Redis 8 / Valkey (L2, Lua & Pub/Sub) Work as One ->](./part-02-sub-millisecond-edge-and-memory-layer.md)
- **Series 2 Companion (System Design)**: [Why 80% of Microservices Become Distributed Monoliths (And How to Enforce Clean Boundaries in Code)](../series-2-cloud-native-blueprint/part-01-bounded-contexts-and-monorepo-governance.md)
- **Series 3 Companion (Java 25 Deep-Dive)**: [Farewell Reactive Boilerplate: Hitting 23,500 RPS & 13.6ms P99 with Java 25 & Spring Boot 4.1](../series-3-java25-and-springboot4/part-01-farewell-reactive-23k-rps-java25.md)
