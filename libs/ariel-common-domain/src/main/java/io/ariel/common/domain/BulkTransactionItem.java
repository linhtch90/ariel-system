package io.ariel.common.domain;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Immutable item representing a single record in a bulk partner payout, payroll, or settlement batch.
 */
public record BulkTransactionItem(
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
