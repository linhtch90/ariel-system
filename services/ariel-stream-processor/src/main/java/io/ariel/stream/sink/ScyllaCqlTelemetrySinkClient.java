package io.ariel.stream.sink;

import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import io.ariel.common.domain.ValidatedTransactionEvent;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.springframework.data.cassandra.core.cql.CqlOperations;

/**
 * Wide-column ScyllaDB / Apache Cassandra CQL sink adapter.
 * Groups micro-batches by {@code (tenant_id, bucket_day)} partition key and executes single-partition
 * {@code UNLOGGED BATCH} writes to avoid cross-partition coordinator overhead.
 */
public class ScyllaCqlTelemetrySinkClient {

    private static final DateTimeFormatter DAY_BUCKET_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd")
            .withZone(ZoneOffset.UTC);

    private static final String CREATE_KEYSPACE_CQL = """
            CREATE KEYSPACE IF NOT EXISTS ariel_telemetry
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
            """;

    private static final String CREATE_TABLE_CQL = """
            CREATE TABLE IF NOT EXISTS ariel_telemetry.events_by_tenant_day (
                tenant_id text,
                bucket_day text,
                occurred_at timestamp,
                transaction_id text,
                correlation_id text,
                account_id text,
                counterparty_id text,
                amount decimal,
                currency text,
                region text,
                risk_score double,
                PRIMARY KEY ((tenant_id, bucket_day), occurred_at, transaction_id)
            ) WITH CLUSTERING ORDER BY (occurred_at DESC, transaction_id ASC)
            """;

    private static final String INSERT_EVENT_CQL = """
            INSERT INTO ariel_telemetry.events_by_tenant_day (
                tenant_id, bucket_day, occurred_at, transaction_id, correlation_id,
                account_id, counterparty_id, amount, currency, region, risk_score
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final CqlOperations cqlOperations;
    private final AtomicBoolean schemaInitialized = new AtomicBoolean(false);

    public ScyllaCqlTelemetrySinkClient(CqlOperations cqlOperations) {
        this.cqlOperations = cqlOperations;
    }

    public void ensureSchema() {
        if (schemaInitialized.compareAndSet(false, true)) {
            try {
                cqlOperations.execute(CREATE_KEYSPACE_CQL);
                cqlOperations.execute(CREATE_TABLE_CQL);
            } catch (RuntimeException e) {
                schemaInitialized.set(false);
                throw e;
            }
        }
    }

    public int writePartitionedBatch(List<ValidatedTransactionEvent> microBatch) {
        if (microBatch == null || microBatch.isEmpty()) {
            return 0;
        }
        ensureSchema();

        // Group strictly by (tenant_id, bucket_day) so each UNLOGGED BATCH targets a single token partition
        Map<String, List<ValidatedTransactionEvent>> byPartition = microBatch.stream()
                .collect(Collectors.groupingBy(ev -> ev.tenantId() + "|" + DAY_BUCKET_FMT.format(ev.occurredAt())));

        for (List<ValidatedTransactionEvent> partitionEvents : byPartition.values()) {
            BatchStatementBuilder batchBuilder = BatchStatement.builder(BatchType.UNLOGGED);
            for (ValidatedTransactionEvent ev : partitionEvents) {
                String bucketDay = DAY_BUCKET_FMT.format(ev.occurredAt());
                batchBuilder.addStatement(SimpleStatement.newInstance(
                        INSERT_EVENT_CQL,
                        ev.tenantId(),
                        bucketDay,
                        ev.occurredAt(),
                        ev.transactionId(),
                        ev.correlationId(),
                        ev.accountId(),
                        ev.counterpartyId(),
                        ev.amount(),
                        ev.currency(),
                        ev.region(),
                        ev.riskScore()
                ));
            }
            cqlOperations.execute(batchBuilder.build());
        }
        return microBatch.size();
    }
}
