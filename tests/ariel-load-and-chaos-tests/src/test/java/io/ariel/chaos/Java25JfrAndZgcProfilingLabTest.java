package io.ariel.chaos;

import io.ariel.cache.RedisIdempotencyService;
import io.ariel.cache.TwoTierNearCache;
import io.ariel.common.context.RequestContext;
import io.ariel.common.context.RequestContextHolder;
import io.ariel.common.domain.LedgerEntryDto;
import io.ariel.common.domain.TransactionCommand;
import io.ariel.common.domain.TransactionReceipt;
import io.ariel.ingestion.client.FastPathClientsConfig.LedgerServiceClient;
import io.ariel.ingestion.client.FastPathClientsConfig.RiskEngineClient;
import io.ariel.ingestion.usecase.IngestionOrchestrationUseCase;
import io.ariel.risk.service.ParallelRiskEvaluationService;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedClass;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Performance Engineering Lab 2 &amp; 3:
 * Programmatic <b>JDK Flight Recorder (JFR)</b> &amp; <b>Generational ZGC</b> Profiler Gate on Java 25.
 * <p>
 * Warms classloading &amp; Jackson 3 serializer caches (mirroring Java 25 AppCDS {@code Dockerfile.java25-cds}
 * + Kubernetes startup warmup), then captures a real {@code .jfr} flight recording across 5,000 concurrent
 * Virtual Thread transactions—enforcing <b>zero steady-state carrier-thread pinning</b>
 * ({@code jdk.VirtualThreadPinned == 0}), <b>zero ZGC allocation stalls</b> ({@code jdk.ZAllocationStall == 0}),
 * and attributing steady-state heap allocations by type.
 */
class Java25JfrAndZgcProfilingLabTest {

    private static final Logger log = LoggerFactory.getLogger(Java25JfrAndZgcProfilingLabTest.class);

    @Test
    void profilesVirtualThreadsAllocationsAndGenerationalZgcViaJdkFlightRecorderWithZeroSteadyStatePinning() throws Exception {
        int warmupTransactions = 250;
        int measuredTransactions = 5_000;
        String runId = UUID.randomUUID().toString();

        var emptyRedisProvider = new StaticListableBeanFactory().getBeanProvider(StringRedisTemplate.class);
        var nearCache = new TwoTierNearCache(null, 100_000, Duration.ofMinutes(5), Duration.ofHours(1));
        var idempotencyService = new RedisIdempotencyService(nearCache, null);
        var riskService = new ParallelRiskEvaluationService(nearCache, emptyRedisProvider, 100L);

        RiskEngineClient riskClient = riskService::evaluate;
        LedgerServiceClient ledgerClient = cmd -> new LedgerEntryDto(
                cmd.transactionId(), cmd.correlationId(), cmd.tenantId(), cmd.accountId(),
                cmd.counterpartyId(), cmd.amount(), cmd.currency(), cmd.region(),
                cmd.riskScore(), new BigDecimal("2500.00"), Instant.now()
        );
        var ingestionUseCase = new IngestionOrchestrationUseCase(
                idempotencyService, riskClient, ledgerClient, JsonMapper.builder().build()
        );

        // Phase 1: Warmup ClassLoader, Jackson 3 Serializer Cache & C2 JIT (eliminates cold BuiltinClassLoader monitor locks)
        for (int w = 0; w < warmupTransactions; w++) {
            var warmCtx = new RequestContext("warm-jfr-" + w, "tenant-jfr-0", "idem-warm-" + runId + "-" + w, Instant.now());
            var warmCmd = new TransactionCommand(
                    "acc-warm-" + (w % 32), "merchant-jfr", new BigDecimal("19.99"),
                    "USD", "US-EAST", "fp-jfr-ok", Map.of("phase", "warmup")
            );
            RequestContextHolder.callWith(warmCtx, () -> ingestionUseCase.processTransaction(warmCmd));
        }

        Path jfrOutputDir = Path.of("build", "jfr");
        Files.createDirectories(jfrOutputDir);
        Path jfrFile = jfrOutputDir.resolve("ariel-fastpath-java25-profile.jfr");

        // Phase 2: Steady-State JFR Recording across 5,000 Concurrent Virtual Thread Transactions
        try (Recording recording = new Recording()) {
            recording.setName("ariel-java25-fastpath-steady-state");
            // Strict 1ms pinning threshold (catches any blocking carrier-thread pin on the steady-state fast path)
            recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(1));
            recording.enable("jdk.VirtualThreadSubmitFailed");
            recording.enable("jdk.ObjectAllocationSample").with("throttle", "300/s");
            recording.enable("jdk.GarbageCollection");
            recording.enable("jdk.ZAllocationStall");
            recording.enable("jdk.CPULoad").withPeriod(Duration.ofMillis(250));

            recording.start();

            Semaphore concurrencyLimiter = new Semaphore(64);
            try (var vtExecutor = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<TransactionReceipt>> futures = new ArrayList<>(measuredTransactions);
                for (int i = 0; i < measuredTransactions; i++) {
                    final int idx = i;
                    futures.add(vtExecutor.submit(() -> {
                        concurrencyLimiter.acquire();
                        try {
                            var ctx = new RequestContext(
                                    "corr-jfr-" + idx,
                                    "tenant-jfr-" + (idx % 8),
                                    "idem-jfr-" + runId + "-" + idx,
                                    Instant.now()
                            );
                            var cmd = new TransactionCommand(
                                    "acc-jfr-" + (idx % 500),
                                    "merchant-jfr",
                                    new BigDecimal("79.99"),
                                    "USD",
                                    "US-EAST",
                                    "fp-jfr-ok",
                                    Map.of("profile", "jfr")
                            );
                            return RequestContextHolder.callWith(ctx, () -> ingestionUseCase.processTransaction(cmd));
                        } finally {
                            concurrencyLimiter.release();
                        }
                    }));
                }
                for (Future<TransactionReceipt> f : futures) {
                    assertThat(f.get().status()).isEqualTo("APPROVED_AND_COMMITTED");
                }
            }

            recording.stop();
            recording.dump(jfrFile);
        }

        assertThat(Files.exists(jfrFile)).isTrue();
        assertThat(Files.size(jfrFile)).isGreaterThan(0L);

        int pinnedEvents = 0;
        int submitFailedEvents = 0;
        int zgcAllocationStalls = 0;
        int gcCycles = 0;
        double maxGcPauseMillis = 0.0;
        Map<String, Long> allocationWeightsByType = new HashMap<>();

        List<RecordedEvent> events = RecordingFile.readAllEvents(jfrFile);
        for (RecordedEvent event : events) {
            // Exclude Test worker JFR startup instrumentation samples so allocation attribution reflects only Virtual Thread workers
            String threadName = event.getThread() != null ? event.getThread().getJavaName() : "";
            switch (event.getEventType().getName()) {
                case "jdk.VirtualThreadPinned" -> pinnedEvents++;
                case "jdk.VirtualThreadSubmitFailed" -> submitFailedEvents++;
                case "jdk.ZAllocationStall" -> zgcAllocationStalls++;
                case "jdk.GarbageCollection" -> {
                    gcCycles++;
                    double pauseMs = event.getDuration().toNanos() / 1_000_000.0;
                    maxGcPauseMillis = Math.max(maxGcPauseMillis, pauseMs);
                }
                case "jdk.ObjectAllocationSample" -> {
                    if (!"Test worker".equals(threadName)) {
                        RecordedClass cls = event.getClass("objectClass");
                        long weight = event.hasField("weight") ? event.getLong("weight") : 1L;
                        if (cls != null) {
                            allocationWeightsByType.merge(cls.getName(), weight, Long::sum);
                        }
                    }
                }
                default -> {
                }
            }
        }

        List<Map.Entry<String, Long>> topAllocators = allocationWeightsByType.entrySet().stream()
                .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                .limit(5)
                .toList();

        log.info("=== JAVA 25 JDK FLIGHT RECORDER (JFR) & GENERATIONAL ZGC STEADY-STATE PROFILE ===");
        log.info("JFR Artifact Path              : {}", jfrFile.toAbsolutePath());
        log.info("Total JFR Events Captured      : {}", events.size());
        log.info("VirtualThreadPinned Events     : {} (Target: 0)", pinnedEvents);
        log.info("VirtualThreadSubmitFailed      : {} (Target: 0)", submitFailedEvents);
        log.info("Generational ZGC Stall Events  : {} (Target: 0)", zgcAllocationStalls);
        log.info("GC Cycles Observed / Max Pause : {} cycles / {} ms",
                gcCycles, String.format("%.3f", maxGcPauseMillis));
        for (Map.Entry<String, Long> alloc : topAllocators) {
            log.info("Top Fast-Path Heap Allocator   : {} (~{} KB sampled weight)",
                    alloc.getKey(), alloc.getValue() / 1024L);
        }

        assertThat(pinnedEvents)
                .as("Warmed steady-state payment fast path must experience zero VirtualThreadPinned events")
                .isZero();
        assertThat(submitFailedEvents).isZero();
        assertThat(zgcAllocationStalls)
                .as("Generational ZGC must experience zero allocation stalls during 5,000-tx burst")
                .isZero();
    }
}
