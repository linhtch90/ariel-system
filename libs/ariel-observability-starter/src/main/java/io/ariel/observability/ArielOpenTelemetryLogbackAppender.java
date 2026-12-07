package io.ariel.observability;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.AppenderBase;
import io.ariel.common.context.RequestContext;
import io.ariel.common.context.RequestContextHolder;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.LoggerProvider;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.context.Context;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.slf4j.event.KeyValuePair;

/**
 * High-performance Logback-to-OpenTelemetry Logs bridge for Spring Boot 4.1.2 and Java 25.
 * <p>
 * Forwards SLF4J {@link ILoggingEvent} records into OpenTelemetry's {@link LoggerProvider}
 * (exported over OTLP {@code :4318/v1/logs} to OpenTelemetry Collector and Grafana Loki),
 * automatically enriching records with W3C trace context, SLF4J MDC fields, structured
 * {@link KeyValuePair} attributes, and Java 25 {@link ScopedValue} correlation metadata
 * (even across forked {@code StructuredTaskScope} child Virtual Threads where ThreadLocal MDC does not copy).
 */
public class ArielOpenTelemetryLogbackAppender extends AppenderBase<ILoggingEvent> {

    public static final String APPENDER_NAME = "ARIEL_OTEL_LOGBACK_APPENDER";

    public static final String ATTR_CORRELATION_ID = "correlationId";
    public static final String ATTR_TENANT_ID = "tenantId";
    public static final String ATTR_IDEMPOTENCY_KEY = "idempotencyKey";
    public static final String ATTR_LOGGER_NAME = "logger.name";
    public static final String ATTR_THREAD_NAME = "thread.name";
    public static final String ATTR_EXCEPTION_TYPE = "exception.type";
    public static final String ATTR_EXCEPTION_MESSAGE = "exception.message";
    public static final String ATTR_EXCEPTION_STACKTRACE = "exception.stacktrace";

    private final LoggerProvider loggerProvider;
    private final ArielLoggingProperties properties;

    public ArielOpenTelemetryLogbackAppender(LoggerProvider loggerProvider, ArielLoggingProperties properties) {
        this.loggerProvider = loggerProvider;
        this.properties = properties == null ? new ArielLoggingProperties() : properties;
        setName(APPENDER_NAME);
    }

    @Override
    protected void append(ILoggingEvent event) {
        if (event == null || loggerProvider == null) {
            return;
        }
        String loggerName = event.getLoggerName() == null ? "root" : event.getLoggerName();
        // Prevent feedback loops from OTLP HTTP/OkHttp exporter internal debug logs
        if (loggerName.startsWith("io.opentelemetry.") || loggerName.startsWith("okhttp3.")) {
            return;
        }

        Instant timestamp = event.getInstant() != null
                ? event.getInstant()
                : Instant.ofEpochMilli(event.getTimeStamp());

        LogRecordBuilder builder = loggerProvider.loggerBuilder(loggerName)
                .build()
                .logRecordBuilder()
                .setTimestamp(timestamp)
                .setObservedTimestamp(Instant.now())
                .setContext(Context.current())
                .setSeverity(mapSeverity(event.getLevel()))
                .setSeverityText(event.getLevel() != null ? event.getLevel().levelStr : "INFO")
                .setBody(event.getFormattedMessage() != null ? event.getFormattedMessage() : "")
                .setAttribute(ATTR_LOGGER_NAME, loggerName);

        if (event.getThreadName() != null) {
            builder.setAttribute(ATTR_THREAD_NAME, event.getThreadName());
        }

        // 1. Apply SLF4J MDC properties (traceId, spanId, correlationId, tenantId, etc.)
        Map<String, String> mdc = event.getMDCPropertyMap();
        if (mdc != null && !mdc.isEmpty()) {
            for (Map.Entry<String, String> entry : mdc.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null && !entry.getValue().isBlank()) {
                    builder.setAttribute(entry.getKey(), entry.getValue());
                }
            }
        }

        // 2. Overlay Java 25 ScopedValue RequestContext if bound (works on child Virtual Threads!)
        if (RequestContextHolder.CONTEXT.isBound()) {
            RequestContext ctx = RequestContextHolder.current();
            builder.setAttribute(ATTR_CORRELATION_ID, ctx.correlationId());
            builder.setAttribute(ATTR_TENANT_ID, ctx.tenantId());
            if (ctx.idempotencyKey() != null && !ctx.idempotencyKey().isBlank()) {
                builder.setAttribute(ATTR_IDEMPOTENCY_KEY, ctx.idempotencyKey());
            }
        }

        // 3. Apply SLF4J 2.0 fluent KeyValuePairs (log.atWarn().addKeyValue(...).log(...))
        List<KeyValuePair> kvPairs = event.getKeyValuePairs();
        if (kvPairs != null && !kvPairs.isEmpty()) {
            for (KeyValuePair kv : kvPairs) {
                if (kv != null && kv.key != null && kv.value != null) {
                    builder.setAttribute(kv.key, String.valueOf(kv.value));
                }
            }
        }

        // 4. Attach structured exception metadata if present
        IThrowableProxy throwableProxy = event.getThrowableProxy();
        if (throwableProxy != null) {
            if (throwableProxy.getClassName() != null) {
                builder.setAttribute(ATTR_EXCEPTION_TYPE, throwableProxy.getClassName());
            }
            if (throwableProxy.getMessage() != null) {
                builder.setAttribute(ATTR_EXCEPTION_MESSAGE, throwableProxy.getMessage());
            }
            if (properties.includeStackTraces()) {
                String stack = ThrowableProxyUtil.asString(throwableProxy);
                if (stack.length() > properties.maxStackTraceLength()) {
                    stack = stack.substring(0, properties.maxStackTraceLength()) + "\n... [truncated]";
                }
                builder.setAttribute(ATTR_EXCEPTION_STACKTRACE, stack);
            }
        }

        builder.emit();
    }

    static Severity mapSeverity(Level level) {
        if (level == null) {
            return Severity.INFO;
        }
        return switch (level.toInt()) {
            case Level.TRACE_INT -> Severity.TRACE;
            case Level.DEBUG_INT -> Severity.DEBUG;
            case Level.INFO_INT -> Severity.INFO;
            case Level.WARN_INT -> Severity.WARN;
            case Level.ERROR_INT -> Severity.ERROR;
            default -> Severity.INFO;
        };
    }
}
