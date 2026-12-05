package io.ariel.batch.job;

import io.ariel.batch.domain.CorruptBatchItemException;
import io.ariel.batch.domain.StagedBatchRow;
import io.ariel.common.domain.LedgerEntryDto;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class KeysetAndPartitionerUnitTest {

    @Test
    void bucketRangePartitionerCreatesIsolatedExecutionContextsPerBucket() {
        var partitioner = new BucketRangePartitioner();
        Map<String, ExecutionContext> partitions = partitioner.partition(8);

        assertThat(partitions).hasSize(8);
        assertThat(partitions.get("partition-bucket-0").getInt(BucketRangePartitioner.CONTEXT_PARTITION_BUCKET)).isZero();
        assertThat(partitions.get("partition-bucket-7").getInt(BucketRangePartitioner.CONTEXT_PARTITION_BUCKET)).isEqualTo(7);
        assertThat(partitions.get("partition-bucket-7").getInt(BucketRangePartitioner.CONTEXT_TOTAL_PARTITIONS)).isEqualTo(8);
    }

    @Test
    @SuppressWarnings("unchecked")
    void keysetStagingItemReaderResumesFromCheckpointedLastSeenSeqOnRestart() {
        JdbcTemplate jdbc = Mockito.mock(JdbcTemplate.class);
        StagedBatchRow row51 = new StagedBatchRow(
                51L, "batch-restart", 2, "item-51", "tenant-1", "acc-1", "merch-1",
                new BigDecimal("100.00"), "USD", "US-EAST", 0.02, Instant.now()
        );

        // Expect reader to seek strictly AFTER checkpointed seq = 50L
        when(jdbc.query(anyString(), any(RowMapper.class), eq("batch-restart"), eq(2), eq(50L), eq(50)))
                .thenReturn(List.of(row51));

        var reader = new KeysetStagingItemReader(jdbc, "batch-restart", 2, 50);

        ExecutionContext savedCheckpoint = new ExecutionContext();
        savedCheckpoint.putLong("ariel.keyset.lastSeenSeq", 50L);

        reader.open(savedCheckpoint);
        StagedBatchRow resumed = reader.read();
        StagedBatchRow endOfStream = reader.read();

        ExecutionContext nextCheckpoint = new ExecutionContext();
        reader.update(nextCheckpoint);

        assertThat(resumed).isEqualTo(row51);
        assertThat(endOfStream).isNull();
        assertThat(nextCheckpoint.getLong("ariel.keyset.lastSeenSeq")).isEqualTo(51L);
    }

    @Test
    void bulkTransactionItemProcessorValidatesCleanRowsAndRejectsPoisonPills() {
        var processor = new BulkTransactionItemProcessor();
        Instant now = Instant.now();

        StagedBatchRow valid = new StagedBatchRow(
                1L, "b-1", 0, "tx-ok", "tenant-1", "acc-1", "merch-1",
                new BigDecimal("250.50"), "USD", "US-EAST", 0.05, now
        );
        LedgerEntryDto out = processor.process(valid);
        assertThat(out).isNotNull();
        assertThat(out.transactionId()).isEqualTo("tx-ok");

        StagedBatchRow negativeAmount = new StagedBatchRow(
                2L, "b-1", 0, "tx-neg", "tenant-1", "acc-1", "merch-1",
                new BigDecimal("-10.00"), "USD", "US-EAST", 0.05, now
        );
        assertThatThrownBy(() -> processor.process(negativeAmount))
                .isInstanceOf(CorruptBatchItemException.class)
                .hasMessageContaining("strictly positive");

        StagedBatchRow sanctioned = new StagedBatchRow(
                3L, "b-1", 0, "tx-sanc", "tenant-1", "acc-1", "merch-1",
                new BigDecimal("100.00"), "USD", "SANCTIONED_REGION", 0.05, now
        );
        assertThatThrownBy(() -> processor.process(sanctioned))
                .isInstanceOf(CorruptBatchItemException.class)
                .hasMessageContaining("sanctioned region");
    }
}
