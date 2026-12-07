package io.ariel.observability;

import io.ariel.common.context.RequestContextHolder;
import org.springframework.boot.json.JsonWriter;
import org.springframework.boot.logging.structured.StructuredLoggingJsonMembersCustomizer;

/**
 * Enriches Spring Boot 4 structured JSON console logs (ECS / Logstash) with Project Ariel's
 * Java 25 {@link ScopedValue} correlation fields ({@code correlationId}, {@code tenantId}, {@code idempotencyKey}),
 * guaranteeing structured JSON log correlation even inside child {@code StructuredTaskScope} Virtual Threads.
 */
public class ArielStructuredLogCustomizer implements StructuredLoggingJsonMembersCustomizer<Object> {

    @Override
    public void customize(JsonWriter.Members<Object> members) {
        members.add(ArielOpenTelemetryLogbackAppender.ATTR_CORRELATION_ID, () ->
                RequestContextHolder.CONTEXT.isBound() ? RequestContextHolder.current().correlationId() : null
        ).whenNotNull();

        members.add(ArielOpenTelemetryLogbackAppender.ATTR_TENANT_ID, () ->
                RequestContextHolder.CONTEXT.isBound() ? RequestContextHolder.current().tenantId() : null
        ).whenNotNull();

        members.add(ArielOpenTelemetryLogbackAppender.ATTR_IDEMPOTENCY_KEY, () ->
                RequestContextHolder.CONTEXT.isBound() ? RequestContextHolder.current().idempotencyKey() : null
        ).whenHasLength();
    }
}
