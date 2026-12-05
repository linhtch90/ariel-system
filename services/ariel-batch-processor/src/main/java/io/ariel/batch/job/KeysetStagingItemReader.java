package io.ariel.batch.job;

import io.ariel.batch.domain.StagedBatchRow;
import java.sql.Timestamp;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStreamException;
import org.springframework.batch.infrastructure.item.ItemStreamReader;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * High-performance Keyset (Seek) Paginated Reader ({@code WHERE item_seq > :lastSeenSeq}).
 * <p>
 * Avoids {@code OFFSET} degradation on multi-million-row tables (maintaining constant O(1) index seek speed)
 * and persists {@code lastSeenSeq} in Spring Batch {@link ExecutionContext} so crashed jobs resume at the exact
 * last committed chunk checkpoint.
 */
public class KeysetStagingItemReader implements ItemStreamReader<StagedBatchRow> {

    private static final String CHECKPOINT_LAST_SEQ_KEY = "ariel.keyset.lastSeenSeq";

    private static final String KEYSET_SEEK_SQL = """
            SELECT item_seq, batch_id, partition_bucket, item_id, tenant_id, account_id,
                   counterparty_id, amount, currency, region, risk_score, occurred_at
            FROM batch_staging_items
            WHERE batch_id = ?
              AND partition_bucket = ?
              AND item_seq > ?
            ORDER BY item_seq ASC
            FETCH FIRST ? ROWS ONLY
            """;

    private final JdbcTemplate jdbcTemplate;
    private final String batchId;
    private final int partitionBucket;
    private final int pageSize;

    private final Queue<StagedBatchRow> pageBuffer = new ArrayDeque<>();
    private long lastSeenSeq = 0L;
    private boolean exhausted = false;

    public KeysetStagingItemReader(JdbcTemplate jdbcTemplate, String batchId, int partitionBucket, int pageSize) {
        this.jdbcTemplate = jdbcTemplate;
        this.batchId = batchId;
        this.partitionBucket = partitionBucket;
        this.pageSize = Math.max(50, pageSize);
    }

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        if (executionContext.containsKey(CHECKPOINT_LAST_SEQ_KEY)) {
            this.lastSeenSeq = executionContext.getLong(CHECKPOINT_LAST_SEQ_KEY);
        }
    }

    @Override
    public StagedBatchRow read() {
        if (pageBuffer.isEmpty() && !exhausted) {
            fetchNextKeysetPage();
        }
        StagedBatchRow next = pageBuffer.poll();
        if (next != null) {
            this.lastSeenSeq = next.itemSeq();
        }
        return next;
    }

    private void fetchNextKeysetPage() {
        List<StagedBatchRow> fetched = jdbcTemplate.query(
                KEYSET_SEEK_SQL,
                (rs, _) -> {
                    Timestamp ts = rs.getTimestamp("occurred_at");
                    return new StagedBatchRow(
                            rs.getLong("item_seq"),
                            rs.getString("batch_id"),
                            rs.getInt("partition_bucket"),
                            rs.getString("item_id"),
                            rs.getString("tenant_id"),
                            rs.getString("account_id"),
                            rs.getString("counterparty_id"),
                            rs.getBigDecimal("amount"),
                            rs.getString("currency"),
                            rs.getString("region"),
                            rs.getDouble("risk_score"),
                            ts != null ? ts.toInstant() : java.time.Instant.now()
                    );
                },
                batchId,
                partitionBucket,
                lastSeenSeq,
                pageSize
        );

        if (fetched.isEmpty()) {
            exhausted = true;
            return;
        }
        if (fetched.size() < pageSize) {
            exhausted = true;
        }
        pageBuffer.addAll(fetched);
    }

    @Override
    public void update(ExecutionContext executionContext) throws ItemStreamException {
        executionContext.putLong(CHECKPOINT_LAST_SEQ_KEY, this.lastSeenSeq);
    }

    @Override
    public void close() throws ItemStreamException {
        pageBuffer.clear();
    }
}
