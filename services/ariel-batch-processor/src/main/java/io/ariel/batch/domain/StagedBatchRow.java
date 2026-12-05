package io.ariel.batch.domain;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Staged bulk row read via O(1) keyset seek pagination.
 */
public record StagedBatchRow(
        long itemSeq,
        String batchId,
        int partitionBucket,
        String itemId,
        String tenantId,
        String accountId,
        String counterpartyId,
        BigDecimal amount,
        String currency,
        String region,
        double riskScore,
        Instant occurredAt
) {
}
