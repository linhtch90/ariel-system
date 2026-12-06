# Security Policy

## Supported Versions

Security patches and dependency updates are actively maintained on the latest release line running **Java 25 LTS** and **Spring Boot 4.1.2+**:

| Version | Java / Spring Boot Baseline | Supported |
| :--- | :--- | :---: |
| **`1.2.x` (`main`)** | Java 25 LTS / Spring Boot 4.1.2 / Spring Batch 6.0.6 | ✅ Yes |
| `< 1.2.0` | Earlier milestones | ❌ Upgrade to `1.2.x` |

---

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report suspected vulnerabilities privately via **[GitHub Private Vulnerability Reporting](https://github.com/linhtch90/ariel-system/security/advisories/new)** on this repository. Include:
1. Affected module(s) and endpoint(s) (e.g., `services:ariel-edge-gateway`, `libs:ariel-cache-starter`).
2. Step-by-step reproduction instructions or a minimal JUnit/`curl` proof-of-concept.
3. Potential impact (e.g., cross-tenant data exposure, injection, denial of service, idempotency bypass).

We aim to acknowledge reports within **48 hours** and publish a coordinated fix and advisory once verified.

---

## Built-In Security & Isolation Controls

Project Ariel incorporates defense-in-depth engineering controls across its data, transport, and runtime layers:

1. **Injection-Safe Polyglot Queries**:
   - **PostgreSQL / JPA / JDBC**: Parameterized Spring Data JPA queries, prepared `JdbcTemplate` statements (`KeysetStagingItemReader`), and Flyway-managed schemas.
   - **ClickHouse OLAP**: Uses ClickHouse's native typed server-side parameter binding (`WHERE tenant_id = {tenantId:String}` with `param_tenantId`) in [`ClickHouseOlapQueryClient`](services/ariel-query-service/src/main/java/io/ariel/query/adapter/ClickHouseOlapQueryClient.java)—never string concatenation.
   - **ScyllaDB / Cassandra**: Uses positional CQL `?` bind markers and clamped `LIMIT` bounds (`Math.clamp(limit, 1, 1000)`) in [`ScyllaTelemetryQueryClient`](services/ariel-query-service/src/main/java/io/ariel/query/adapter/ScyllaTelemetryQueryClient.java).
2. **Perimeter Abuse & Replay Protection**:
   - **Per-Tenant Token-Bucket Rate Limiting**: Atomic Redis Lua scripts in [`RedisTokenBucketRateLimiter`](services/ariel-edge-gateway/src/main/java/io/ariel/gateway/ratelimit/RedisTokenBucketRateLimiter.java) prevent noisy-neighbor tenants from exhausting downstream compute.
   - **Tenant-Namespaced Idempotency Locks**: `ariel:idemp:{tenantId}:{idempotencyKey}` prevents cross-tenant key collisions and replay double-spending.
3. **Sanitized Error Responses (RFC 9457 `ProblemDetail`)**:
   - [`GlobalProblemDetailExceptionHandler`](libs/ariel-observability-starter/src/main/java/io/ariel/observability/GlobalProblemDetailExceptionHandler.java) returns structured RFC 9457 `ProblemDetail` payloads with `correlationId` and `tenantId` without leaking internal JVM stack traces or SQL details to external callers.
4. **Hardened Container Runtime**:
   - [`deploy/docker/Dockerfile.java25-cds`](deploy/docker/Dockerfile.java25-cds) runs on a minimal JRE image (`eclipse-temurin:25-jre-noble`) under a dedicated unprivileged system user (`ariel:10001`).

---

## Production Deployment Checklist

When deploying Project Ariel beyond local development into a production environment:
- Place `ariel-edge-gateway` behind a TLS 1.3 ingress controller / API gateway enforcing mTLS or OAuth2/JWT bearer validation (`spring-boot-starter-oauth2-resource-server`) and bind `tenantId` from verified JWT claims rather than raw client headers.
- Supply all database, Redis, Kafka, ClickHouse, and ScyllaDB credentials via Kubernetes Secrets / Vault environment variables (never commit real secrets to `application.yml`).
- Restrict internal microservice ports (`8081`–`8086`) using Kubernetes `NetworkPolicy` so only `ariel-edge-gateway` and authorized mesh callers can reach internal endpoints.
