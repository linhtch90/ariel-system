package io.ariel.stream.sink;

import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchType;
import io.ariel.cache.TwoTierNearCache;
import io.ariel.common.domain.ValidatedTransactionEvent;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.data.cassandra.core.cql.CqlOperations;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class PolyglotClientsTest {

    @Test
    void clickHouseHttpSinkInitializesMergeTreeSchemaOnceAndStreamsJsonEachRowBatch() {
        List<String> capturedBodies = new ArrayList<>();
        List<String> capturedUris = new ArrayList<>();

        RestClient restClient = RestClient.builder()
                .baseUrl("http://localhost:8123")
                .requestFactory((uri, httpMethod) -> new MockClientHttpRequest(httpMethod, uri) {
                    @Override
                    protected ClientHttpResponse executeInternal() {
                        capturedUris.add(uri.toString());
                        capturedBodies.add(getBodyAsString(StandardCharsets.UTF_8));
                        return new MockClientHttpResponse(
                                new ByteArrayInputStream(new byte[0]),
                                HttpStatus.OK
                        );
                    }
                })
                .build();

        var sinkClient = new ClickHouseHttpSinkClient(restClient, JsonMapper.builder().build());
        var ev1 = sampleEvent("tx-ch-1", "tenant-ch", "2026-12-06T10:00:00Z");
        var ev2 = sampleEvent("tx-ch-2", "tenant-ch", "2026-12-06T10:01:00Z");

        int written1 = sinkClient.insertMicroBatch(List.of(ev1, ev2));
        int written2 = sinkClient.insertMicroBatch(List.of(ev1));

        assertThat(written1).isEqualTo(2);
        assertThat(written2).isEqualTo(1);
        // 2 DDL statements on first batch + 2 INSERT statements = 4 total HTTP calls
        assertThat(capturedBodies).hasSize(4);
        assertThat(capturedBodies.get(0)).contains("CREATE DATABASE IF NOT EXISTS ariel_analytics");
        assertThat(capturedBodies.get(1)).contains("ENGINE = MergeTree");
        assertThat(capturedUris.get(2)).contains("FORMAT%20JSONEachRow");
        assertThat(capturedBodies.get(2).trim().lines().count()).isEqualTo(2L);
        assertThat(capturedBodies.get(2)).contains("\"transaction_id\":\"tx-ch-1\"");
    }

    @Test
    void scyllaCqlSinkGroupsMicroBatchIntoSinglePartitionUnloggedBatches() {
        CqlOperations cqlOps = Mockito.mock(CqlOperations.class);
        var scyllaClient = new ScyllaCqlTelemetrySinkClient(cqlOps);

        // Two events on 2026-12-06 for tenant-a (same partition), one on 2026-12-07 (second partition)
        var e1 = sampleEvent("tx-s1", "tenant-a", "2026-12-06T08:00:00Z");
        var e2 = sampleEvent("tx-s2", "tenant-a", "2026-12-06T09:00:00Z");
        var e3 = sampleEvent("tx-s3", "tenant-a", "2026-12-07T09:00:00Z");

        int written = scyllaClient.writePartitionedBatch(List.of(e1, e2, e3));
        assertThat(written).isEqualTo(3);

        // Verify schema DDL executed once (keyspace + table)
        verify(cqlOps, times(2)).execute(anyString());

        // Verify 2 partition-scoped UNLOGGED BATCH statements executed
        ArgumentCaptor<BatchStatement> batchCaptor = ArgumentCaptor.forClass(BatchStatement.class);
        verify(cqlOps, times(2)).execute(batchCaptor.capture());

        List<BatchStatement> batches = batchCaptor.getAllValues();
        assertThat(batches).allSatisfy(b -> assertThat(b.getBatchType()).isEqualTo(BatchType.UNLOGGED));
        assertThat(batches.stream().mapToInt(BatchStatement::size).sum()).isEqualTo(3);

        // Verify PolyglotAnalyticsSink delegates to both clients and invalidates L1/L2 cache
        var nearCache = new TwoTierNearCache(null, 100, Duration.ofMinutes(1), Duration.ofMinutes(5));
        ClickHouseHttpSinkClient chMock = Mockito.mock(ClickHouseHttpSinkClient.class);
        Mockito.when(chMock.insertMicroBatch(List.of(e1))).thenReturn(1);
        var polyglotSink = new PolyglotAnalyticsSink(nearCache, scyllaClient, chMock);
        assertThat(polyglotSink.writeClickHouseOlapBatch(List.of(e1))).isEqualTo(1);
        assertThat(polyglotSink.writeScyllaTimeSeriesBatch(List.of(e1))).isEqualTo(1);
        assertThat(polyglotSink.updateRedisAndInvalidateProjections(List.of(e1))).isEqualTo(1);
        verify(chMock).insertMicroBatch(List.of(e1));
    }

    private static ValidatedTransactionEvent sampleEvent(String txId, String tenantId, String isoInstant) {
        return new ValidatedTransactionEvent(
                "ev-" + txId,
                txId,
                "corr-" + txId,
                tenantId,
                "acc-1",
                "merch-1",
                new BigDecimal("125.50"),
                "USD",
                "US-EAST",
                0.12,
                new BigDecimal("1000.00"),
                Instant.parse(isoInstant)
        );
    }
}
