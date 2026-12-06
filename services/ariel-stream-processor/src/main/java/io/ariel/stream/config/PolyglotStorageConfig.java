package io.ariel.stream.config;

import com.datastax.oss.driver.api.core.CqlSession;
import io.ariel.stream.sink.ClickHouseHttpSinkClient;
import io.ariel.stream.sink.ScyllaCqlTelemetrySinkClient;
import java.net.InetSocketAddress;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.cassandra.core.cql.CqlOperations;
import org.springframework.data.cassandra.core.cql.CqlTemplate;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

@Configuration
public class PolyglotStorageConfig {

    @Bean
    @ConditionalOnProperty(name = "ariel.clickhouse.enabled", havingValue = "true")
    public ClickHouseHttpSinkClient clickHouseHttpSinkClient(
            RestClient.Builder restClientBuilder,
            JsonMapper jsonMapper,
            @Value("${ariel.clickhouse.url:http://localhost:8123}") String clickHouseUrl,
            @Value("${ariel.clickhouse.user:ariel}") String clickHouseUser,
            @Value("${ariel.clickhouse.password:ariel}") String clickHousePassword
    ) {
        RestClient client = restClientBuilder
                .baseUrl(clickHouseUrl)
                .defaultHeader("X-ClickHouse-User", clickHouseUser)
                .defaultHeader("X-ClickHouse-Key", clickHousePassword)
                .build();
        return new ClickHouseHttpSinkClient(client, jsonMapper);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = "ariel.scylla.enabled", havingValue = "true")
    public CqlSession scyllaCqlSession(
            @Value("${ariel.scylla.host:localhost}") String host,
            @Value("${ariel.scylla.port:9042}") int port,
            @Value("${ariel.scylla.datacenter:datacenter1}") String datacenter
    ) {
        return CqlSession.builder()
                .addContactPoint(new InetSocketAddress(host, port))
                .withLocalDatacenter(datacenter)
                .build();
    }

    @Bean
    @ConditionalOnProperty(name = "ariel.scylla.enabled", havingValue = "true")
    public ScyllaCqlTelemetrySinkClient scyllaCqlTelemetrySinkClient(CqlSession scyllaCqlSession) {
        CqlOperations cqlOperations = new CqlTemplate(scyllaCqlSession);
        return new ScyllaCqlTelemetrySinkClient(cqlOperations);
    }
}
