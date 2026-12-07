package io.ariel.observability;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import io.opentelemetry.api.logs.LoggerProvider;
import org.slf4j.ILoggerFactory;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;

/**
 * Lifecycle bridge that attaches {@link ArielOpenTelemetryLogbackAppender} to Logback's root logger
 * when an OpenTelemetry {@link LoggerProvider} is active in the Spring application context, and cleanly
 * detaches it on shutdown.
 */
public class ArielOpenTelemetryLogbackRegistrar implements InitializingBean, DisposableBean {

    private final LoggerProvider loggerProvider;
    private final ArielLoggingProperties properties;
    private ArielOpenTelemetryLogbackAppender appender;

    public ArielOpenTelemetryLogbackRegistrar(LoggerProvider loggerProvider, ArielLoggingProperties properties) {
        this.loggerProvider = loggerProvider;
        this.properties = properties == null ? new ArielLoggingProperties() : properties;
    }

    @Override
    public void afterPropertiesSet() {
        if (!properties.otlpBridgeEnabled() || loggerProvider == null) {
            return;
        }
        ILoggerFactory factory = LoggerFactory.getILoggerFactory();
        if (factory instanceof LoggerContext loggerContext) {
            Logger rootLogger = loggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
            rootLogger.detachAppender(ArielOpenTelemetryLogbackAppender.APPENDER_NAME);

            ArielOpenTelemetryLogbackAppender candidate =
                    new ArielOpenTelemetryLogbackAppender(loggerProvider, properties);
            candidate.setContext(loggerContext);
            candidate.start();
            rootLogger.addAppender(candidate);
            this.appender = candidate;
        }
    }

    @Override
    public void destroy() {
        ILoggerFactory factory = LoggerFactory.getILoggerFactory();
        if (factory instanceof LoggerContext loggerContext) {
            Logger rootLogger = loggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
            rootLogger.detachAppender(ArielOpenTelemetryLogbackAppender.APPENDER_NAME);
        }
        if (this.appender != null) {
            this.appender.stop();
            this.appender = null;
        }
    }
}
