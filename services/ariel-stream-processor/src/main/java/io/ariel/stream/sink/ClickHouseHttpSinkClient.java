package io.ariel.stream.sink;

import io.ariel.common.domain.ValidatedTransactionEvent;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

/**
 * High-speed ClickHouse OLAP sink using ClickHouse's native HTTP {@code JSONEachRow} bulk streaming protocol.
 * Appends micro-batches into a columnar {@code MergeTree} table partitioned by month and ordered by
 * {@code (tenant_id, occurred_at, transaction_id)}.
 */
public class ClickHouseHttpSinkClient {

    private static final String CREATE_DB_DDL = "CREATE DATABASE IF NOT EXISTS ariel_analytics";

    private static final String CREATE_TABLE_DDL = """
            CREATE TABLE IF NOT EXISTS ariel_analytics.transaction_events (
                event_id String,
                transaction_id String,
                correlation_id String,
                tenant_id LowCardinality(String),
                account_id String,
                counterparty_id String,
                amount Decimal(19, 4),
                currency LowCardinality(String),
                region LowCardinality(String),
                risk_score Float64,
                resulting_balance Decimal(19, 4),
                occurred_at DateTime64(3, 'UTC')
            ) ENGINE = MergeTree
            PARTITION BY toYYYYMM(occurred_at)
            ORDER BY (tenant_id, occurred_at, transaction_id)
            """;

    private static final String INSERT_QUERY =
            "INSERT INTO ariel_analytics.transaction_events FORMAT JSONEachRow";

    private final RestClient restClient;
    private final JsonMapper jsonMapper;
    private final AtomicBoolean schemaInitialized = new AtomicBoolean(false);

    public ClickHouseHttpSinkClient(RestClient restClient, JsonMapper jsonMapper) {
        this.restClient = restClient;
        this.jsonMapper = jsonMapper;
    }

    public void ensureSchema() {
        if (schemaInitialized.compareAndSet(false, true)) {
            try {
                executeDdl(CREATE_DB_DDL);
                executeDdl(CREATE_TABLE_DDL);
            } catch (RuntimeException e) {
                schemaInitialized.set(false);
                throw e;
            }
        }
    }

    public int insertMicroBatch(List<ValidatedTransactionEvent> microBatch) {
        if (microBatch == null || microBatch.isEmpty()) {
            return 0;
        }
        ensureSchema();

        StringBuilder ndjson = new StringBuilder(microBatch.size() * 256);
        for (ValidatedTransactionEvent ev : microBatch) {
            Map<String, Object> row = new LinkedHashMap<>(12);
            row.put("event_id", ev.eventId());
            row.put("transaction_id", ev.transactionId());
            row.put("correlation_id", ev.correlationId());
            row.put("tenant_id", ev.tenantId());
            row.put("account_id", ev.accountId());
            row.put("counterparty_id", ev.counterpartyId());
            row.put("amount", ev.amount());
            row.put("currency", ev.currency());
            row.put("region", ev.region());
            row.put("risk_score", ev.riskScore());
            row.put("resulting_balance", ev.resultingBalance());
            row.put("occurred_at", ev.occurredAt().toEpochMilli());
            ndjson.append(jsonMapper.writeValueAsString(row)).append('\n');
        }

        restClient.post()
                .uri(uriBuilder -> uriBuilder.path("/").queryParam("query", INSERT_QUERY).build())
                .contentType(MediaType.TEXT_PLAIN)
                .body(ndjson.toString())
                .retrieve()
                .toBodilessEntity();

        return microBatch.size();
    }

    private void executeDdl(String ddl) {
        restClient.post()
                .uri("/")
                .contentType(MediaType.TEXT_PLAIN)
                .body(ddl)
                .retrieve()
                .toBodilessEntity();
    }
}
