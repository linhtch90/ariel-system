package io.ariel.observability;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized Resilience4j CircuitBreaker and SemaphoreBulkhead configuration properties
 * tunable via {@code application.yml} or Kubernetes environment variables ({@code ARIEL_RESILIENCE_*}).
 */
@ConfigurationProperties(prefix = "ariel.resilience")
public record ArielResilienceProperties(
        float failureRateThreshold,
        int slidingWindowSize,
        long waitDurationInOpenStateMs,
        long slowCallDurationThresholdMs,
        float slowCallRateThreshold,
        int bulkheadMaxConcurrentCalls,
        long bulkheadMaxWaitDurationMs
) {
    public ArielResilienceProperties {
        failureRateThreshold = failureRateThreshold <= 0 ? 50.0f : failureRateThreshold;
        slidingWindowSize = slidingWindowSize <= 0 ? 100 : slidingWindowSize;
        waitDurationInOpenStateMs = waitDurationInOpenStateMs <= 0 ? 10_000L : waitDurationInOpenStateMs;
        slowCallDurationThresholdMs = slowCallDurationThresholdMs <= 0 ? 200L : slowCallDurationThresholdMs;
        slowCallRateThreshold = slowCallRateThreshold <= 0 ? 80.0f : slowCallRateThreshold;
        bulkheadMaxConcurrentCalls = bulkheadMaxConcurrentCalls <= 0 ? 500 : bulkheadMaxConcurrentCalls;
        bulkheadMaxWaitDurationMs = bulkheadMaxWaitDurationMs < 0 ? 10L : bulkheadMaxWaitDurationMs;
    }

    public static ArielResilienceProperties defaults() {
        return new ArielResilienceProperties(50.0f, 100, 10_000L, 200L, 80.0f, 500, 10L);
    }
}
