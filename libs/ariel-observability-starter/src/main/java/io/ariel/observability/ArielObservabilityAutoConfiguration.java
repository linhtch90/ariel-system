package io.ariel.observability;

import io.ariel.common.context.RequestContextHolder;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedBulkheadMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.http.client.ClientHttpRequestInitializer;

@AutoConfiguration
@EnableConfigurationProperties(ArielResilienceProperties.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class ArielObservabilityAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public ScopedValueCorrelationFilter scopedValueCorrelationFilter() {
        return new ScopedValueCorrelationFilter();
    }

    @Bean
    @ConditionalOnMissingBean
    public GlobalProblemDetailExceptionHandler globalProblemDetailExceptionHandler() {
        return new GlobalProblemDetailExceptionHandler();
    }

    @Bean
    @ConditionalOnMissingBean
    public CircuitBreakerRegistry arielCircuitBreakerRegistry(
            ArielResilienceProperties props,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(props.failureRateThreshold())
                .slidingWindowSize(props.slidingWindowSize())
                .waitDurationInOpenState(Duration.ofMillis(props.waitDurationInOpenStateMs()))
                .slowCallDurationThreshold(Duration.ofMillis(props.slowCallDurationThresholdMs()))
                .slowCallRateThreshold(props.slowCallRateThreshold())
                .build();

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(config);
        MeterRegistry meterRegistry = meterRegistryProvider.getIfAvailable();
        if (meterRegistry != null) {
            TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry);
        }
        return registry;
    }

    @Bean
    @ConditionalOnMissingBean
    public BulkheadRegistry arielBulkheadRegistry(
            ArielResilienceProperties props,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        BulkheadConfig config = BulkheadConfig.custom()
                .maxConcurrentCalls(props.bulkheadMaxConcurrentCalls())
                .maxWaitDuration(Duration.ofMillis(props.bulkheadMaxWaitDurationMs()))
                .build();

        BulkheadRegistry registry = BulkheadRegistry.of(config);
        MeterRegistry meterRegistry = meterRegistryProvider.getIfAvailable();
        if (meterRegistry != null) {
            TaggedBulkheadMetrics.ofBulkheadRegistry(registry).bindTo(meterRegistry);
        }
        return registry;
    }

    /**
     * Automatically propagates ScopedValue correlation, tenant, and idempotency headers
     * to all outgoing RestClient / @HttpExchange requests.
     */
    @Bean
    public ClientHttpRequestInitializer arielContextPropagationInitializer() {
        return request -> {
            var ctx = RequestContextHolder.current();
            request.getHeaders().set(RequestContextHolder.HEADER_CORRELATION_ID, ctx.correlationId());
            request.getHeaders().set(RequestContextHolder.HEADER_TENANT_ID, ctx.tenantId());
            request.getHeaders().set(RequestContextHolder.HEADER_IDEMPOTENCY_KEY, ctx.idempotencyKey());
        };
    }
}
