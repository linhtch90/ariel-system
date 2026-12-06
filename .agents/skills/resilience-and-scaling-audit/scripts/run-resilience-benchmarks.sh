#!/usr/bin/env bash
set -euo pipefail

# Runs Project Ariel's Resilience4j observability tests + 10k VT load + 50k batch + backpressure + chaos suites
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"

echo "==> Running Micrometer-bound Resilience4j + Load, Batch, Backpressure & Chaos Verification..."
cd "${REPO_ROOT}"
./gradlew \
    :libs:ariel-observability-starter:test \
    :tests:ariel-load-and-chaos-tests:test \
    --rerun-tasks \
    --no-daemon
echo "==> Resilience & Scaling Audit Suite PASSED."
