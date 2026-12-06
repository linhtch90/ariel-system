package io.ariel.query.adapter;

import io.ariel.common.domain.ValidatedTransactionEvent;
import java.math.BigDecimal;
import java.util.List;
import org.springframework.data.cassandra.core.cql.CqlOperations;

/**
 * Queries point-in-time and daily time-series partitions from ScyllaDB / Cassandra
 * keyed by {@code ((tenant_id, bucket_day), occurred_at DESC)}.
 */
public class ScyllaTelemetryQueryClient {

    private static final String QUERY_PARTITION_CQL = """
            SELECT transaction_id, correlation_id, tenant_id, account_id, counterparty_id,
                   amount, currency, region, risk_score, occurred_at
            FROM ariel_telemetry.events_by_tenant_day
            WHERE tenant_id = ? AND bucket_day = ?
            LIMIT ?
            """;

    private final CqlOperations cqlOperations;

    public ScyllaTelemetryQueryClient(CqlOperations cqlOperations) {
        this.cqlOperations = cqlOperations;
    }

    public List<ValidatedTransactionEvent> queryTenantDayTelemetry(String tenantId, String bucketDay, int limit) {
        int safeLimit = Math.clamp(limit, 1, 1000);
        return cqlOperations.query(
                QUERY_PARTITION_CQL,
                (row, _) -> new ValidatedTransactionEvent(
                        row.getString("transaction_id"),
                        row.getString("transaction_id"),
                        row.getString("correlation_id"),
                        row.getString("tenant_id"),
                        row.getString("account_id"),
                        row.getString("counterparty_id"),
                        row.getBigDecimal("amount"),
                        row.getString("currency"),
                        row.getString("region"),
                        row.getDouble("risk_score"),
                        BigDecimal.ZERO,
                        row.getInstant("occurred_at")
                ),
                tenantId,
                bucketDay,
                safeLimit
        );
    }
}
