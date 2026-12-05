package io.ariel.common.domain;

import java.time.Instant;

/**
 * Telemetry &amp; execution status snapshot of a partitioned batch job run.
 */
public record BatchJobExecutionDto(
        long executionId,
        String jobName,
        String correlationId,
        String tenantId,
        String status,
        String exitCode,
        long recordsRead,
        long recordsWritten,
        long recordsSkipped,
        int partitionsExecuted,
        long durationMillis,
        Instant startedAt,
        Instant completedAt
) {
}
