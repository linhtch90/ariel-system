package io.ariel.common.domain;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * End-of-Day (EOD) tenant settlement &amp; reconciliation report produced by the batch processor.
 */
public record TenantSettlementSummaryDto(
        String settlementId,
        String settlementDate,
        String tenantId,
        long settledCount,
        BigDecimal totalSettledVolume,
        double averageRiskScore,
        long discrepancyCount,
        Instant generatedAt
) {
}
