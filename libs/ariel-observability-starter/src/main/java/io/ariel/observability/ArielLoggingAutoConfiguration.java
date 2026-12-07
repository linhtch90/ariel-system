package io.ariel.observability;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.logs.LoggerProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures Project Ariel's centralized Logback-to-OpenTelemetry Logs bridge across
 * all HTTP, Kafka Stream, and Spring Batch microservices.
 */
@AutoConfiguration
@ConditionalOnClass({LoggerProvider.class, ch.qos.logback.classic.LoggerContext.class})
@EnableConfigurationProperties(ArielLoggingProperties.class)
public class ArielLoggingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ariel.logging", name = "otlp-bridge-enabled", havingValue = "true", matchIfMissing = true)
    public ArielOpenTelemetryLogbackRegistrar arielOpenTelemetryLogbackRegistrar(
            ObjectProvider<LoggerProvider> loggerProvider,
            ObjectProvider<OpenTelemetry> openTelemetryProvider,
            ArielLoggingProperties properties
    ) {
        LoggerProvider resolved = loggerProvider.getIfAvailable();
        if (resolved == null) {
            OpenTelemetry otel = openTelemetryProvider.getIfAvailable();
            if (otel != null) {
                resolved = otel.getLogsBridge();
            }
        }
        return new ArielOpenTelemetryLogbackRegistrar(resolved, properties);
    }
}
