---
title: "How Microservices Talk: Why We Chose HTTP (@HttpExchange) Over gRPC, Plus API Gateways"
published: false
description: "Learn service-to-service calls in Spring Boot 4 with @HttpExchange, why we chose HTTP/JSON over gRPC, header propagation, and API Gateways."
tags: beginners, springboot, java, architecture
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/data-flow-sequence.png
---

In [Part 3](./part-03-database-per-service-and-distributed-transactions.md), we gave `ariel-ledger-service` (`:8083`) its own database. Now `ariel-ingestion-service` (`:8081`) needs to call `ariel-risk-engine` (`:8082`) and `ariel-ledger-service` (`:8083`) over the network.

When beginners design service-to-service communication, two big questions pop up immediately:
1. **"Should microservices talk using HTTP/JSON or gRPC?"**
2. **"How do I call another Spring Boot service cleanly without old `RestTemplate` boilerplate, lost logs, or cascading hangs?"**

In **Part 4**, we will explain why [**Project Ariel**](https://github.com/linhtch90/ariel-system) deliberately uses **HTTP/JSON over Spring's `@HttpExchange` + Virtual Threads instead of gRPC**, how correlation IDs follow a request across services, and why an **API Gateway (`:8080`)** guards the front door.

{% github linhtch90/ariel-system %}

---

## 1. HTTP/JSON vs. gRPC: Why Project Ariel Chose HTTP

If you read Hacker News or system design threads, you will often hear: *"Real microservices must use gRPC and Protocol Buffers!"*

Wait—Project Ariel processes **23,500+ requests per second at 13.6ms P99 latency**, and **it does not use gRPC anywhere**. Every synchronous hop between `:8080`, `:8081`, `:8082`, and `:8083` uses **HTTP + JSON**. Why?

Let's compare the two honestly so you know when to pick each:

| Dimension | HTTP + JSON (`@HttpExchange` + `RestClient`) | gRPC + Protocol Buffers (`protoc`) |
| :--- | :--- | :--- |
| **Developer & Beginner Simplicity** | **Zero codegen**. Reuse standard Java `record` DTOs directly. | Requires `.proto` schema files, `protoc` Gradle plugins, and mapping generated Builder classes to domain objects. |
| **Debugging at 2:00 AM** | Run `curl` or read plain human-readable JSON in logs and browser dev tools. | Binary wire format—requires `grpcurl` + matching `.proto` descriptors to inspect payloads. |
| **Spring Ecosystem Fit** | Native in `spring-boot-starter-restclient` + RFC 9457 `ProblemDetail` errors out of the box. | Requires extra gRPC starters, separate Netty/servlet server ports, and custom `StatusRuntimeException` error mappers. |
| **Load Balancing & Gateways** | Works effortlessly with standard HTTP proxies, browsers, and REST API Gateways. | Uses long-lived HTTP/2 connections (requires L7 HTTP/2-aware load balancers so pods get even traffic). |
| **Performance in Java 25** | With **Virtual Threads**, persistent HTTP keep-alive pools, and **Jackson 3**, internal hops take **sub-millisecond serialization overhead**. | Smaller binary payloads & bi-directional streaming; shines for ultra-dense polyglot meshes (e.g., Java $\leftrightarrow$ Go/C++ streaming millions of tiny telemetry frames). |

### Our Architectural Verdict
When your microservices are written in Java/Spring Boot and exchange compact JSON commands (~300 bytes), **the bottleneck is almost never JSON vs. Protobuf—it is database I/O and network hops**.
- By pairing **Spring Boot 4.1 `@HttpExchange`** with **Java 25 Virtual Threads** and **Jackson 3 (`tools.jackson.databind.json.JsonMapper`)**, we hit our `<15ms P99` latency target while keeping the codebase dramatically simpler to build, test with `MockMvc`, and debug with `curl`!
- *When SHOULD you pick gRPC?* When you need persistent bi-directional streaming, strict cross-language code generation across 5+ programming languages, or huge nested payloads where binary compression saves major bandwidth.

---

## 2. Calling Another Service the Modern Way: `@HttpExchange`

Forget legacy `RestTemplate` (in maintenance mode) and you don't even need third-party OpenFeign anymore! Spring Framework 7 includes **Declarative HTTP Interfaces (`@HttpExchange`)** backed by `RestClient`.

You simply write a plain Java interface describing the remote endpoint, and Spring generates the HTTP client implementation for you! Look at [`FastPathClientsConfig.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/client/FastPathClientsConfig.java) in `ariel-ingestion-service`:

```java
@Configuration
public class FastPathClientsConfig {

    // 1. Declare remote microservice endpoints as clean Java interfaces!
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

    // 2. Bind the interface to a base URL from application.yml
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

Now inside your `@Service` class, calling `ariel-risk-engine` over HTTP looks as clean as calling a local method:

```java
RiskDecision decision = riskEngineClient.evaluate(riskRequest);
```

And notice `${ariel.services.risk-url:http://localhost:8082}`: on your laptop it defaults to `localhost:8082`, while in Kubernetes an environment variable `RISK_SERVICE_URL=http://ariel-risk-engine:8082` points it to the cluster DNS—zero code changes!

---

## 3. Passing Correlation IDs So You Don't Lose Your Mind Debugging

Imagine 500 customers check out at the same second, and one payment fails deep inside `ariel-ledger-service`. How do you find which logs in `Gateway`, `Ingestion`, `Risk`, and `Ledger` belong to that single click?

You stamp every incoming request at the front door with a unique **`X-Correlation-Id`** header and forward it on **every** service-to-service HTTP call!

In [`ArielObservabilityAutoConfiguration.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/ArielObservabilityAutoConfiguration.java), we register one tiny `ClientHttpRequestInitializer` bean:

```java
@Bean
public ClientHttpRequestInitializer arielContextPropagationInitializer() {
    return request -> {
        var ctx = RequestContextHolder.current(); // Stored safely in a Java 25 ScopedValue!
        request.getHeaders().set("X-Correlation-Id", ctx.correlationId());
        request.getHeaders().set("X-Tenant-Id", ctx.tenantId());
        request.getHeaders().set("Idempotency-Key", ctx.idempotencyKey());
    };
}
```

Because Spring injects that initializer into `RestClient.Builder` automatically, **no developer ever has to remember to manually copy headers** when calling another service!

---

## 4. Never Trust the Network: Deadlines & Circuit Breakers

In a monolith, a method call never fails because a router dropped a cable. Between microservices, **remote services will occasionally slow down or restart**.

If `Risk Engine` hangs for 30 seconds and `Ingestion` waits forever, thousands of incoming requests will pile up until `Ingestion` crashes too (a **cascading failure**). Always protect remote calls with two seatbelts (wired in [`IngestionOrchestrationUseCase.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/java/io/ariel/ingestion/usecase/IngestionOrchestrationUseCase.java)):

1. **Timeouts / Deadlines**: Refuse to wait longer than your budget (e.g., `2,000ms` max per downstream call).
2. **Circuit Breaker (Resilience4j)**: Just like an electrical breaker in your house—if 50% of calls to a downstream service are failing, the Circuit Breaker **trips OPEN** and fails fast (`HTTP 503 Service Unavailable`) for a few seconds so the struggling downstream service has breathing room to recover!

---

## 5. Why Put an API Gateway (`:8080`) in Front?

Finally, why shouldn't Alice's mobile app call `:8081` for payments, `:8085` for payment history, and `:8086` for batch settlements directly?

```text
                        ┌──► [:8081 Ingestion Service]  (POST /api/v1/transactions)
 [Mobile / Web App] ──► [:8080 Edge Gateway] ──► [:8085 Query Service] (GET /api/v1/analytics/...)
 (Talks to 1 URL!)      └──► [:8086 Batch Processor]    (POST /api/v1/batch/jobs/launch)
```

Putting **`ariel-edge-gateway` (`:8080`)** ([`EdgeGatewayController.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/web/EdgeGatewayController.java)) at the perimeter gives you:
- **One Single URL for Clients**: You can split or move internal microservices tomorrow without forcing users to update their mobile app.
- **Perimeter Rate Limiting**: [`RedisTokenBucketRateLimiter.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java) blocks noisy or abusive tenants (`HTTP 429 Too Many Requests`) right at the front gate before they waste CPU inside your core ledger!

---

## 6. Test the HTTP Chain Locally

Run the automated HTTP integration tests for both the Gateway and Ingestion Service—they verify `@HttpExchange` routing, header propagation, and duplicate protection in seconds:

```bash
./gradlew :services:ariel-edge-gateway:test :services:ariel-ingestion-service:test --no-daemon
```

---

## Series Navigation & Where to Go Next

You now know how synchronous HTTP microservices talk cleanly! Next, in **Part 5**, we will step into the **asynchronous and high-speed side** of microservices: adding **Redis caching** and building a real **Apache Kafka Stream Processor** (`ariel-stream-processor`) with micro-batching and Dead-Letter Queues!

- **Previous in Series 0**: [<- Part 3 — Database-Per-Service & Distributed Transactions](./part-03-database-per-service-and-distributed-transactions.md)
- **Next in Series 0**: [Part 5 — Caching & Stream Processing for Beginners: Redis Speedups, Kafka Consumers & Dead-Letter Queues ->](./part-05-caching-and-kafka-stream-processing.md)
- **Senior Companion Deep-Dive**: [Series 1, Part 1 — The Build & Runtime Backbone: Wiring Java 25, Spring Boot 4.1, Gradle 9 & AppCDS Docker](../series-1-anatomy-of-the-stack/part-01-build-and-runtime-backbone.md)
