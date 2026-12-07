package io.ariel.observability;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized configuration properties for Project Ariel's OpenTelemetry &amp; structured logging pipeline.
 */
@ConfigurationProperties(prefix = "ariel.logging")
public record ArielLoggingProperties(
        boolean otlpBridgeEnabled,
        boolean includeStackTraces,
        int maxStackTraceLength
) {
    public ArielLoggingProperties() {
        this(true, true, 4096);
    }

    public ArielLoggingProperties {
        maxStackTraceLength = maxStackTraceLength <= 0 ? 4096 : maxStackTraceLength;
    }
}
