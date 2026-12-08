#!/usr/bin/env bash
set -euo pipefail

# Runs Project Ariel's 4-Suite Performance Engineering & JVM Profiling Lab:
#   1. OpenLoopCoordinatedOmissionBenchmarkTest (HdrHistogram P50..P99.99 + ScopedValue/Jackson3 microbenchmarks)
#   2. Java25JfrAndZgcProfilingLabTest (Programmatic JDK Flight Recorder .jfr dump + zero pinning & ZGC verification)
#   3. DatabaseWireAndSqlPlanBenchmarkTest (SQL EXPLAIN index plan + Keyset vs OFFSET + JDBC batch wire speedup)
#   4. QueueingTheoryAndUslSaturationTest (Universal Scalability Law & Little's Law saturation knee sweep)

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
cd "${REPO_ROOT}"

echo "==> Running Project Ariel Performance Engineering & Java 25 JFR Profiling Lab..."
./gradlew :tests:ariel-load-and-chaos-tests:test \
  --tests "*OpenLoopCoordinatedOmissionBenchmarkTest" \
  --tests "*Java25JfrAndZgcProfilingLabTest" \
  --tests "*DatabaseWireAndSqlPlanBenchmarkTest" \
  --tests "*QueueingTheoryAndUslSaturationTest" \
  --rerun-tasks --no-daemon

JFR_PATH="tests/ariel-load-and-chaos-tests/build/jfr/ariel-fastpath-java25-profile.jfr"
if [[ -f "${JFR_PATH}" ]]; then
    echo "==> JFR Flight Recording artifact ready for JDK Mission Control / jfr CLI inspection:"
    echo "    jfr summary ${JFR_PATH}"
fi
