package io.ariel.query.adapter;

import io.ariel.common.domain.AnalyticsSummaryDto;
import java.math.BigDecimal;
import java.time.Instant;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Executes parameterized real-time OLAP aggregation queries against ClickHouse {@code MergeTree}
 * using ClickHouse's injection-safe {@code {tenantId:String}} HTTP parameter binding.
 */
public class ClickHouseOlapQueryClient {

    private static final String TENANT_SUMMARY_SQL = """
            SELECT
                count() AS totalTransactions,
                toString(coalesce(sum(amount), toDecimal64(0, 4))) AS totalVolume,
                coalesce(avg(risk_score), 0.0) AS averageRiskScore,
                coalesce(quantile(0.99)(risk_score), 0.0) AS p99RiskScore,
                countIf(risk_score >= 0.55) AS highRiskCount
            FROM ariel_analytics.transaction_events
            WHERE tenant_id = {tenantId:String}
            FORMAT JSONEachRow
            """;

    private final RestClient restClient;
    private final JsonMapper jsonMapper;

    public ClickHouseOlapQueryClient(RestClient restClient, JsonMapper jsonMapper) {
        this.restClient = restClient;
        this.jsonMapper = jsonMapper;
    }

    public AnalyticsSummaryDto queryTenantSummary(String tenantId) {
        String responseBody = restClient.post()
                .uri(uriBuilder -> uriBuilder
                        .path("/")
                        .queryParam("param_tenantId", tenantId)
                        .build())
                .contentType(MediaType.TEXT_PLAIN)
                .body(TENANT_SUMMARY_SQL)
                .retrieve()
                .body(String.class);

        if (responseBody == null || responseBody.isBlank()) {
            return new AnalyticsSummaryDto(tenantId, 0L, BigDecimal.ZERO, 0.0, 0.0, 0L, Instant.now());
        }

        JsonNode row = jsonMapper.readTree(responseBody.trim());
        long totalTx = row.path("totalTransactions").asLong(0L);
        String volStr = row.path("totalVolume").asString("0");
        BigDecimal totalVol = (volStr == null || volStr.isBlank()) ? BigDecimal.ZERO : new BigDecimal(volStr);
        double avgRisk = row.path("averageRiskScore").asDouble(0.0);
        double p99Risk = row.path("p99RiskScore").asDouble(0.0);
        long highRisk = row.path("highRiskCount").asLong(0L);

        return new AnalyticsSummaryDto(
                tenantId,
                totalTx,
                totalVol,
                avgRisk,
                p99Risk,
                highRisk,
                Instant.now()
        );
    }
}
