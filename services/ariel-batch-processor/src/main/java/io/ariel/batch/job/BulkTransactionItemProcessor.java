package io.ariel.batch.job;

import io.ariel.batch.domain.CorruptBatchItemException;
import io.ariel.batch.domain.StagedBatchRow;
import io.ariel.common.domain.LedgerEntryDto;
import java.math.BigDecimal;
import org.springframework.batch.infrastructure.item.ItemProcessor;

/**
 * Validates staged bulk items before high-speed batch ledger insertion.
 * Throws {@link CorruptBatchItemException} on poison-pill records so Spring Batch's
 * fault-tolerant step skips and routes them to {@code batch_dead_letters} / {@code ariel.batch.dlq}.
 */
public class BulkTransactionItemProcessor implements ItemProcessor<StagedBatchRow, LedgerEntryDto> {

    private static final BigDecimal MAX_SINGLE_BATCH_AMOUNT = new BigDecimal("5000000.00");

    @Override
    public LedgerEntryDto process(StagedBatchRow row) {
        if (row.amount() == null || row.amount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new CorruptBatchItemException(row, "Amount must be strictly positive, got: " + row.amount());
        }
        if (row.amount().compareTo(MAX_SINGLE_BATCH_AMOUNT) > 0) {
            throw new CorruptBatchItemException(row, "Amount exceeds batch hard cap: " + row.amount());
        }
        if (row.accountId() == null || row.accountId().isBlank()) {
            throw new CorruptBatchItemException(row, "Missing required accountId");
        }
        if ("SANCTIONED_REGION".equalsIgnoreCase(row.region())) {
            throw new CorruptBatchItemException(row, "Blocked sanctioned region: " + row.region());
        }
        if (row.riskScore() >= 0.85) {
            throw new CorruptBatchItemException(row, "Risk score exceeds batch compliance threshold: " + row.riskScore());
        }

        return new LedgerEntryDto(
                row.itemId(),
                "batch-" + row.batchId(),
                row.tenantId(),
                row.accountId(),
                row.counterpartyId(),
                row.amount(),
                row.currency(),
                row.region(),
                row.riskScore(),
                row.amount(),
                row.occurredAt()
        );
    }
}
