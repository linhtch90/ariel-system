package io.ariel.batch.domain;

/**
 * Domain exception thrown when a bulk batch item violates business or compliance invariants,
 * triggering Spring Batch fault-tolerant skip &amp; Dead Letter Queue quarantine.
 */
public class CorruptBatchItemException extends RuntimeException {

    private final StagedBatchRow offendingRow;

    public CorruptBatchItemException(StagedBatchRow offendingRow, String message) {
        super(message);
        this.offendingRow = offendingRow;
    }

    public StagedBatchRow getOffendingRow() {
        return offendingRow;
    }
}
