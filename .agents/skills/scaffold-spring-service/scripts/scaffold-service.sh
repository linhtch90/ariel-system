#!/usr/bin/env bash
set -euo pipefail

# Deterministic Scaffolder for Java 25 + Spring Boot 4.1.2 Microservices in Project Ariel
# Usage: ./scaffold-service.sh [--dry-run] <service-name> <port> <subpackage>
# Example: ./scaffold-service.sh ariel-notification-service 8087 notification

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
DRY_RUN=false

if [[ "${1:-}" == "--dry-run" ]]; then
    DRY_RUN=true
    shift
fi

if [[ $# -ne 3 ]]; then
    echo "Usage: $0 [--dry-run] <service-name> <port> <subpackage>" >&2
    echo "Example: $0 --dry-run ariel-notification-service 8087 notification" >&2
    exit 1
fi

SERVICE_NAME="$1"
PORT="$2"
SUBPKG="$3"

if [[ ! "${SERVICE_NAME}" =~ ^ariel-[a-z0-9-]+$ ]]; then
    echo "ERROR: <service-name> must match '^ariel-[a-z0-9-]+$' (got '${SERVICE_NAME}')." >&2
    exit 1
fi

if [[ ! "${PORT}" =~ ^[0-9]+$ ]] || (( PORT < 8087 || PORT > 65535 )); then
    echo "ERROR: <port> must be >= 8087 (ports 8080-8086 are reserved for core Ariel services; got '${PORT}')." >&2
    exit 1
fi

if [[ ! "${SUBPKG}" =~ ^[a-z][a-z0-9]*$ ]]; then
    echo "ERROR: <subpackage> must be a valid lowercase Java package identifier (got '${SUBPKG}')." >&2
    exit 1
fi

SERVICE_DIR="${REPO_ROOT}/services/${SERVICE_NAME}"
if [[ -e "${SERVICE_DIR}" ]]; then
    echo "ERROR: Service directory already exists: ${SERVICE_DIR}" >&2
    exit 1
fi

# Convert ariel-notification-service -> ArielNotificationServiceApplication
CLASS_PREFIX="$(echo "${SERVICE_NAME}" | awk -F'-' '{for(i=1;i<=NF;i++){printf toupper(substr($i,1,1)) substr($i,2)}}')"
APP_CLASS="${CLASS_PREFIX}Application"
JAVA_BASE="src/main/java/io/ariel/${SUBPKG}"
TEST_BASE="src/test/java/io/ariel/${SUBPKG}"

echo "==> Scaffolding '${SERVICE_NAME}' (port ${PORT}, package io.ariel.${SUBPKG}, app ${APP_CLASS})"
if [[ "${DRY_RUN}" == "true" ]]; then
    echo "    [DRY-RUN] Would create ${SERVICE_DIR}/build.gradle"
    echo "    [DRY-RUN] Would create ${SERVICE_DIR}/${JAVA_BASE}/{web,service,client,domain}"
    echo "    [DRY-RUN] Would create ${SERVICE_DIR}/${JAVA_BASE}/${APP_CLASS}.java"
    echo "    [DRY-RUN] Would create ${SERVICE_DIR}/src/main/resources/application.yml"
    echo "    [DRY-RUN] Would create ${SERVICE_DIR}/${TEST_BASE}/${APP_CLASS}Test.java"
    echo "    [DRY-RUN] Would register include 'services:${SERVICE_NAME}' in settings.gradle"
    exit 0
fi

mkdir -p \
    "${SERVICE_DIR}/${JAVA_BASE}/web" \
    "${SERVICE_DIR}/${JAVA_BASE}/service" \
    "${SERVICE_DIR}/${JAVA_BASE}/client" \
    "${SERVICE_DIR}/${JAVA_BASE}/domain" \
    "${SERVICE_DIR}/src/main/resources" \
    "${SERVICE_DIR}/${TEST_BASE}"

cat > "${SERVICE_DIR}/build.gradle" <<'EOF'
plugins {
    id 'ariel.spring-boot-service'
}

dependencies {
    implementation project(':libs:ariel-common-domain')
    implementation project(':libs:ariel-observability-starter')
    implementation project(':libs:ariel-cache-starter')
    implementation libs.spring.boot.starter.restclient
}
EOF

cat > "${SERVICE_DIR}/${JAVA_BASE}/${APP_CLASS}.java" <<EOF
package io.ariel.${SUBPKG};

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class ${APP_CLASS} {

    public static void main(String[] args) {
        SpringApplication.run(${APP_CLASS}.class, args);
    }
}
EOF

cat > "${SERVICE_DIR}/src/main/resources/application.yml" <<EOF
server:
  port: ${PORT}
  shutdown: graceful

spring:
  application:
    name: ${SERVICE_NAME}
  threads:
    virtual:
      enabled: true
  lifecycle:
    timeout-per-shutdown-phase: 30s

logging:
  structured:
    format:
      console: \${ARIEL_LOG_FORMAT:}
  pattern:
    correlation: "[\${spring.application.name},%X{traceId:-},%X{spanId:-},corr=%X{correlationId:-},tenant=%X{tenantId:-}] "

management:
  opentelemetry:
    logging:
      export:
        otlp:
          endpoint: \${OTEL_EXPORTER_OTLP_LOGS_ENDPOINT:http://localhost:4318/v1/logs}
  endpoints:
    web:
      exposure:
        include: health,info,prometheus,metrics
  endpoint:
    health:
      probes:
        enabled: true
      show-details: always
EOF

cat > "${SERVICE_DIR}/${TEST_BASE}/${APP_CLASS}Test.java" <<EOF
package io.ariel.${SUBPKG};

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "management.otlp.metrics.export.enabled=false"
})
class ${APP_CLASS}Test {

    @Test
    void contextLoadsOnJava25VirtualThreads() {
    }
}
EOF

if ! grep -Fq "services:${SERVICE_NAME}" "${REPO_ROOT}/settings.gradle"; then
    printf "\ninclude 'services:%s'\n" "${SERVICE_NAME}" >> "${REPO_ROOT}/settings.gradle"
fi

echo "==> Created ${SERVICE_DIR} and registered 'services:${SERVICE_NAME}' in settings.gradle."
echo "==> Next: Register new @RestController/@Service classes in ArielArchitectureGovernanceTest and run:"
echo "    ./gradlew :services:${SERVICE_NAME}:check :tests:ariel-load-and-chaos-tests:test"
