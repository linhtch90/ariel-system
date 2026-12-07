package io.ariel.observability;

import io.ariel.common.context.RequestContext;
import io.ariel.common.context.RequestContextHolder;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.StructuredTaskScope;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.json.JsonWriter;

import static org.assertj.core.api.Assertions.assertThat;

class CentralizedLoggingPipelineTest {

    private static final Logger log = LoggerFactory.getLogger(CentralizedLoggingPipelineTest.class);

    static final class CapturingLogRecordExporter implements LogRecordExporter {
        private final List<LogRecordData> records = new CopyOnWriteArrayList<>();

        @Override
        public CompletableResultCode export(Collection<LogRecordData> logs) {
            records.addAll(logs);
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }

        List<LogRecordData> records() {
            return records;
        }
    }

    @Test
    void bridgesSlf4jAndChildVirtualThreadScopedValuesIntoOpenTelemetryLogRecords() throws Exception {
        CapturingLogRecordExporter exporter = new CapturingLogRecordExporter();
        ArielLoggingProperties props = new ArielLoggingProperties(true, true, 512);

        try (SdkLoggerProvider sdkLoggerProvider = SdkLoggerProvider.builder()
                .addLogRecordProcessor(SimpleLogRecordProcessor.create(exporter))
                .build()) {

            ArielOpenTelemetryLogbackRegistrar registrar =
                    new ArielOpenTelemetryLogbackRegistrar(sdkLoggerProvider, props);
            registrar.afterPropertiesSet();
            try {
                RequestContext ctx = new RequestContext(
                        "corr-loki-777",
                        "tenant-fintech",
                        "idem-loki-999",
                        Instant.now()
                );

                // Fork a child Virtual Thread inside StructuredTaskScope WITHOUT copying ThreadLocal MDC!
                RequestContextHolder.callWith(ctx, () -> {
                    assertThat(MDC.get("correlationId")).isNull();

                    try (var scope = StructuredTaskScope.open(
                            StructuredTaskScope.Joiner.<Void>awaitAllSuccessfulOrThrow())) {
                        scope.fork(() -> {
                            log.atWarn()
                                    .addKeyValue("errorCode", "RISK_REJECTED_VELOCITY")
                                    .setCause(new IllegalStateException("Velocity threshold exceeded"))
                                    .log("Transaction blocked inside child Virtual Thread");
                            return null;
                        });
                        scope.join();
                    }
                    return null;
                });

                // Internal OTel/OkHttp logger noise must be filtered out to prevent exporter feedback loops
                LoggerFactory.getLogger("io.opentelemetry.exporter.internal.http.HttpExporter")
                        .debug("Internal exporter frame");

            } finally {
                registrar.destroy();
            }
        }

        List<LogRecordData> matching = exporter.records().stream()
                .filter(r -> r.getBodyValue() != null
                        && r.getBodyValue().asString().contains("Transaction blocked inside child Virtual Thread"))
                .toList();

        assertThat(matching).hasSize(1);
        LogRecordData record = matching.getFirst();
        assertThat(record.getSeverity()).isEqualTo(Severity.WARN);
        assertThat(record.getAttributes().get(AttributeKey.stringKey("correlationId"))).isEqualTo("corr-loki-777");
        assertThat(record.getAttributes().get(AttributeKey.stringKey("tenantId"))).isEqualTo("tenant-fintech");
        assertThat(record.getAttributes().get(AttributeKey.stringKey("idempotencyKey"))).isEqualTo("idem-loki-999");
        assertThat(record.getAttributes().get(AttributeKey.stringKey("errorCode"))).isEqualTo("RISK_REJECTED_VELOCITY");
        assertThat(record.getAttributes().get(AttributeKey.stringKey("exception.type")))
                .isEqualTo(IllegalStateException.class.getName());
        assertThat(record.getAttributes().get(AttributeKey.stringKey("exception.stacktrace")))
                .contains("Velocity threshold exceeded");

        assertThat(exporter.records())
                .noneMatch(r -> r.getBodyValue() != null && r.getBodyValue().asString().contains("Internal exporter frame"));
    }

    @Test
    void structuredLogCustomizerEnrichesSpringBootJsonLogsFromScopedValue() {
        ArielStructuredLogCustomizer customizer = new ArielStructuredLogCustomizer();
        JsonWriter<Object> writer = JsonWriter.of(members -> {
            members.add("message", "payment-committed");
            customizer.customize(members);
        });

        RequestContext ctx = new RequestContext("corr-json-01", "tenant-json", "idem-json-02", Instant.now());
        RequestContextHolder.runWith(ctx, () -> {
            String json = writer.writeToString(new Object());
            assertThat(json)
                    .contains("\"correlationId\":\"corr-json-01\"")
                    .contains("\"tenantId\":\"tenant-json\"")
                    .contains("\"idempotencyKey\":\"idem-json-02\"");
        });
    }
}
