package io.ariel.query.adapter;

import io.ariel.cache.TwoTierNearCache;
import io.ariel.common.domain.AnalyticsSummaryDto;
import io.ariel.common.domain.ValidatedTransactionEvent;
import io.ariel.query.service.AnalyticsQueryService;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.cassandra.core.cql.CqlOperations;
import org.springframework.data.cassandra.core.cql.RowMapper;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

class PolyglotQueryClientsTest {

    @Test
    void clickHouseOlapClientBindsTenantParameterAndParsesJsonEachRowAggregation() {
        AtomicReference<String> capturedUri = new AtomicReference<>();
        String clickHouseJsonRow = """
                {"totalTransactions":4200,"totalVolume":"984500.7500","averageRiskScore":0.065,"p99RiskScore":0.74,"highRiskCount":19}
                """;

        RestClient restClient = RestClient.builder()
                .baseUrl("http://localhost:8123")
                .requestFactory((uri, httpMethod) -> new MockClientHttpRequest(httpMethod, uri) {
                    @Override
                    protected ClientHttpResponse executeInternal() {
                        capturedUri.set(uri.toString());
                        return new MockClientHttpResponse(
                                new ByteArrayInputStream(clickHouseJsonRow.getBytes(StandardCharsets.UTF_8)),
                                HttpStatus.OK
                        );
                    }
                })
                .build();

        var mapper = JsonMapper.builder().build();
        var chClient = new ClickHouseOlapQueryClient(restClient, mapper);
        var nearCache = new TwoTierNearCache(null, 100, Duration.ofMinutes(1), Duration.ofMinutes(5));
        var queryService = new AnalyticsQueryService(nearCache, mapper, chClient, null);

        AnalyticsSummaryDto summary = queryService.getTenantSummary("tenant-olap-live");

        assertThat(capturedUri.get()).contains("param_tenantId=tenant-olap-live");
        assertThat(summary.tenantId()).isEqualTo("tenant-olap-live");
        assertThat(summary.totalTransactions()).isEqualTo(4200L);
        assertThat(summary.totalVolume()).isEqualByComparingTo("984500.7500");
        assertThat(summary.p99RiskScore()).isEqualTo(0.74);
        assertThat(summary.highRiskCount()).isEqualTo(19L);
    }

    @Test
    void scyllaTelemetryClientQueriesPartitionWithClampedLimit() {
        CqlOperations cqlOps = Mockito.mock(CqlOperations.class);
        var sample = new ValidatedTransactionEvent(
                "tx-tel-1", "tx-tel-1", "corr-1", "tenant-scylla", "acc-9", "merch-2",
                new BigDecimal("88.00"), "USD", "EU-WEST", 0.05, BigDecimal.ZERO,
                Instant.parse("2026-12-06T12:00:00Z")
        );

        when(cqlOps.query(anyString(), any(RowMapper.class), eq("tenant-scylla"), eq("2026-12-06"), eq(1000)))
                .thenReturn(List.of(sample));

        var scyllaClient = new ScyllaTelemetryQueryClient(cqlOps);
        var nearCache = new TwoTierNearCache(null, 100, Duration.ofMinutes(1), Duration.ofMinutes(5));
        var queryService = new AnalyticsQueryService(nearCache, JsonMapper.builder().build(), null, scyllaClient);

        List<ValidatedTransactionEvent> events = queryService.getTenantTelemetry("tenant-scylla", "2026-12-06", 5000);
        assertThat(events).hasSize(1);
        assertThat(events.getFirst().transactionId()).isEqualTo("tx-tel-1");
    }
}
