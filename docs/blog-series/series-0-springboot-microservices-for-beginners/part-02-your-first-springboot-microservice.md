---
title: "Your First Spring Boot Microservice: Controllers, Java Record DTOs, Validation & Clean Errors"
published: false
description: "Build a clean Spring Boot 4 microservice from scratch using Virtual Threads, @RestController, Java record DTOs, @Valid, and RFC 9457 ProblemDetail."
tags: beginners, springboot, java, webdev
series: "Spring Boot Microservices from Scratch"
cover_image: https://raw.githubusercontent.com/linhtch90/ariel-system/main/docs/architecture/system-architecture.png
---

In [Part 1](./part-01-from-monolith-to-microservices.md), we zoomed out and watched a $50 payment travel across 7 microservices in [**Project Ariel**](https://github.com/linhtch90/ariel-system). Now let's zoom all the way in and answer the hands-on question every beginner has:

**"What does one clean, production-grade Spring Boot microservice actually look like inside?"**

Many older Spring tutorials teach outdated habits—hundreds of lines of getter/setter boilerplate, raw `String` error messages, and manual thread pools. In **Part 2**, we will build our mental blueprint using **modern Java 25 and Spring Boot 4.1**, writing less code that is safer, faster, and much easier to read.

{% github linhtch90/ariel-system %}

---

## 1. Anatomy of a Clean Microservice Folder

Open [`services/ariel-risk-engine`](https://github.com/linhtch90/ariel-system/tree/main/services/ariel-risk-engine) (our Fraud Guard on port `:8082`) and look at how few files a focused microservice actually needs:

```text
services/ariel-risk-engine/
├── build.gradle                                  # Dependencies (~12 lines!)
└── src/main/
    ├── java/io/ariel/risk/
    │   ├── RiskEngineApplication.java            # @SpringBootApplication entry point
    │   ├── web/
    │   │   └── RiskEvaluationController.java     # HTTP layer (@RestController)
    │   └── service/
    │       └── ParallelRiskEvaluationService.java# Business logic (@Service)
    └── resources/
        └── application.yml                       # Port, app name & Virtual Threads
```

Keep these three layers separate in every microservice you build:
1. **`web/` (`@RestController`)**: Speaks HTTP and JSON. Validates input and delegates immediately to the service layer.
2. **`service/` (`@Service`)**: Pure business rules (no `HttpServletRequest` or HTTP status codes mixed in if avoidable).
3. **`domain/` (or shared `record` DTOs)**: The data shapes your service accepts, processes, and returns.

---

## 2. Step 1: Configuration & Enabling Virtual Threads in One Line

Every Spring Boot microservice starts with [`application.yml`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-ingestion-service/src/main/resources/application.yml). Look at lines 1–12:

```yaml
server:
  port: 8081
  shutdown: graceful

spring:
  application:
    name: ariel-ingestion-service
  threads:
    virtual:
      enabled: true
```

Two tiny settings here save beginners massive headaches later:
- **`server.shutdown: graceful`**: When you deploy a new version, Spring stops accepting *new* requests and gives in-flight payments a few seconds to finish cleanly instead of slamming the door mid-request.
- **`spring.threads.virtual.enabled: true`**: Traditional Java servers allocate heavy OS threads (~1 MB RAM each), capping out around a few hundred concurrent requests while waiting on databases. Turning on **Java 25 Virtual Threads** lets Spring handle **tens of thousands of concurrent requests** while you still write simple, normal top-to-bottom Java code!

---

## 3. Step 2: Immutable DTOs with Java `record` + Bean Validation

When a client sends JSON to your microservice, **never** trust the input blindly—someone will eventually send a negative payment amount (`-50.00`) or an empty `accountId`.

In modern Java, you don't need 80-line classes or Lombok annotations for JSON payloads (**DTOs — Data Transfer Objects**). A **Java `record`** gives you an immutable class, constructor, getters, `equals()`, `hashCode()`, and Jackson JSON serialization automatically!

Here is [`TransactionCommand.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-common-domain/src/main/java/io/ariel/common/domain/TransactionCommand.java) from `libs/ariel-common-domain`:

```java
package io.ariel.common.domain;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import java.util.Map;

public record TransactionCommand(
        @NotBlank(message = "accountId is required")
        String accountId,

        @NotBlank(message = "counterpartyId is required")
        String counterpartyId,

        @NotNull(message = "amount is required")
        @DecimalMin(value = "0.01", message = "amount must be strictly positive")
        BigDecimal amount,

        @NotBlank(message = "currency is required")
        String currency,

        @NotBlank(message = "region is required")
        String region,

        String deviceFingerprint,
        Map<String, String> metadata
) {
    // Compact constructor: guarantees metadata is never null and cannot be mutated!
    public TransactionCommand {
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }
}
```

> **Tip for Financial Apps**: Always use `BigDecimal` (never `double` or `float`) for money! Floating-point binary math turns `0.1 + 0.2` into `0.30000000000000004`.

---

## 4. Step 3: Writing a Thin, Clean `@RestController`

Because validation annotations live on the `record`, our HTTP controller stays tiny and readable. Look at [`RiskEvaluationController.java`](https://github.com/linhtch90/ariel-system/blob/main/services/ariel-risk-engine/src/main/java/io/ariel/risk/web/RiskEvaluationController.java):

```java
@RestController
@RequestMapping("/api/v1/risk")
public class RiskEvaluationController {

    private final ParallelRiskEvaluationService evaluationService;

    // Constructor injection: Spring automatically wires the @Service bean
    public RiskEvaluationController(ParallelRiskEvaluationService evaluationService) {
        this.evaluationService = evaluationService;
    }

    @PostMapping("/evaluate")
    public RiskDecision evaluate(@Valid @RequestBody RiskEvaluationRequest request) {
        return evaluationService.evaluate(request);
    }
}
```

Notice what happens when a request arrives at `POST /api/v1/risk/evaluate`:
1. `@RequestBody` parses the incoming JSON into `RiskEvaluationRequest`.
2. `@Valid` checks every `@NotBlank` and `@DecimalMin` rule **before** `evaluate(...)` even runs. If anything is missing, Spring throws `MethodArgumentNotValidException` automatically.
3. Notice `/api/v1/...` in the path—versioning your URLs from day one lets you evolve `/api/v2/` later without breaking mobile apps in the wild.

---

## 5. Step 4: Standardized Error Responses (`ProblemDetail` / RFC 9457)

What happens if Service A returns `{"error": "bad input"}`, Service B returns `{"msg": "failed", "code": 99}`, and Service C dumps a 60-line HTML stack trace? Frontend developers and calling microservices go crazy trying to parse errors!

Spring Boot 4 natively supports **RFC 9457 `ProblemDetail`**—an industry-standard JSON envelope for HTTP errors. By placing one `@RestControllerAdvice` class ([`GlobalProblemDetailExceptionHandler.java`](https://github.com/linhtch90/ariel-system/blob/main/libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java)) in our shared starter, **all 7 microservices** automatically return the exact same clean error format:

```java
@RestControllerAdvice
public class GlobalProblemDetailExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
        String errors = ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .collect(Collectors.joining(", "));

        ProblemDetail detail = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, errors);
        detail.setTitle("VALIDATION_FAILED");
        detail.setType(URI.create("https://ariel.io/errors/validation-failed"));
        detail.setProperty("correlationId", RequestContextHolder.current().correlationId());
        detail.setProperty("timestamp", Instant.now().toString());
        return detail;
    }
}
```

Now, if a beginner sends `"amount": -5` to *any* microservice in Project Ariel, they get back a crystal-clear `HTTP 400 Bad Request` JSON response—never a raw stack trace:

```json
{
  "type": "https://ariel.io/errors/validation-failed",
  "title": "VALIDATION_FAILED",
  "status": 400,
  "detail": "amount: amount must be strictly positive",
  "correlationId": "9f8c2a10-4b1e-4d77-8e1a-0c33d291a801",
  "timestamp": "2026-12-07T10:15:30Z"
}
```

---

## 6. Run & Test It Yourself

You can boot `ariel-risk-engine` locally right now and send it a live `curl` request:

```bash
# Terminal 1: Start the Risk Engine microservice on port 8082
./gradlew :services:ariel-risk-engine:bootRun

# Terminal 2: Test valid JSON vs invalid negative amount
curl -i -X POST http://localhost:8082/api/v1/risk/evaluate \
  -H "Content-Type: application/json" \
  -d '{
    "tenantId": "tenant-demo",
    "accountId": "acc-100",
    "counterpartyId": "coffee-shop",
    "amount": 5.50,
    "currency": "USD",
    "region": "US-EAST"
  }'
```

Or run the automated test for our error handler and controllers without starting any server:

```bash
./gradlew :libs:ariel-observability-starter:test :services:ariel-risk-engine:test --no-daemon
```

---

## Series Navigation & Where to Go Next

Our microservice can accept validated JSON and return clean responses—but everything disappears if the server restarts! In **Part 3**, we will connect PostgreSQL, Spring Data JPA, and Flyway, and answer the biggest question in microservices architecture: **How do you guarantee distributed transactions when every service has its own database?**

- **Previous in Series 0**: [<- Part 1 — From Monolith to Microservices: What They Actually Are](./part-01-from-monolith-to-microservices.md)
- **Next in Series 0**: [Part 3 — Database-Per-Service & Distributed Transactions: JPA, Flyway & The Outbox Pattern ->](./part-03-database-per-service-and-distributed-transactions.md)
- **Senior Companion Deep-Dive**: [Series 2, Part 2 — Engineering a `<15ms P99` Latency Budget: API Gateways, Hop Deadlines & RFC 9457 Error Contracts](../series-2-cloud-native-blueprint/part-02-latency-budgets-gateways-and-error-contracts.md)
