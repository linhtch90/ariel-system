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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.LockSupport;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Performance Engineering Lab 1:
 * <ol>
 *   <li>Demonstrates <b>Coordinated Omission</b> in closed-loop benchmarks vs. Open-Loop Constant-Arrival-Rate
 *       and {@link Histogram#copyCorrectedForCoordinatedOmission(long)} across {@code P50 -> P99.99 -> Max}.</li>
 *   <li>Executes JIT-warmed, dead-code-elimination-guarded microbenchmarks comparing Java 25 {@link ScopedValue}
 *       context propagation against {@link InheritableThreadLocal} and measuring Jackson 3 {@code record} throughput.</li>
 * </ol>
 */
class OpenLoopCoordinatedOmissionBenchmarkTest {

    private static final Logger log = LoggerFactory.getLogger(OpenLoopCoordinatedOmissionBenchmarkTest.class);

    // Volatile sink prevents C2 JIT dead-code elimination (JMH Blackhole equivalent)
    private static volatile Object BLACKHOLE;

    @Test
    void exposesCoordinatedOmissionTailLatencyAndMeasuresTrueOpenLoopHdrHistogramSpectrum() throws Exception {
        int totalRequests = 2_000;
        long targetInterArrivalMicros = 250L; // Open-loop schedule: 4,000 req/sec (1 arrival every 250 µs)
        String runId = UUID.randomUUID().toString();

        var emptyRedisProvider = new StaticListableBeanFactory().getBeanProvider(StringRedisTemplate.class);
        var nearCache = new TwoTierNearCache(null, 50_000, Duration.ofMinutes(5), Duration.ofHours(1));
        var idempotencyService = new RedisIdempotencyService(nearCache, null);
        var riskService = new ParallelRiskEvaluationService(nearCache, emptyRedisProvider, 100L);
        JsonMapper mapper = JsonMapper.builder().build();

        RiskEngineClient riskClient = riskService::evaluate;
        // Inject a realistic 25ms downstream hiccup at request window [1000..1004] (e.g., NVMe fsync / network retransmit)
        LedgerServiceClient ledgerClient = cmd -> {
            if (cmd.accountId().endsWith("-stall")) {
                LockSupport.parkNanos(Duration.ofMillis(25).toNanos());
            }
            return new LedgerEntryDto(
                    cmd.transactionId(), cmd.correlationId(), cmd.tenantId(), cmd.accountId(),
                    cmd.counterpartyId(), cmd.amount(), cmd.currency(), cmd.region(),
                    cmd.riskScore(), new BigDecimal("5000.00"), Instant.now()
            );
        };

        var ingestionUseCase = new IngestionOrchestrationUseCase(idempotencyService, riskClient, ledgerClient, mapper);

        // C2 JIT Warmup
        for (int w = 0; w < 300; w++) {
            var ctx = new RequestContext("warm-" + w, "tenant-warm", "idem-warm-" + runId + "-" + w, Instant.now());
            var cmd = new TransactionCommand("acc-w", "merch-w", new BigDecimal("10.00"), "USD", "US-EAST", "fp-ok", Map.of());
            BLACKHOLE = RequestContextHolder.callWith(ctx, () -> ingestionUseCase.processTransaction(cmd));
        }

        // Histogram 1: Naive closed-loop service-time measurement (starts clock AFTER acquiring concurrency permit)
        Histogram closedLoopRaw = new ConcurrentHistogram(1L, 10_000_000L, 3);
        // Histogram 2: True Open-Loop customer latency (measures from scheduled arrival timestamp -> completion!)
        Histogram openLoopTrue = new ConcurrentHistogram(1L, 10_000_000L, 3);

        Semaphore singleWorkerBottleneck = new Semaphore(4);
        long baseScheduleNanos = System.nanoTime();

        try (var vtExecutor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<TransactionReceipt>> futures = new ArrayList<>(totalRequests);
            for (int i = 0; i < totalRequests; i++) {
                final int idx = i;
                final long scheduledArrivalNanos = baseScheduleNanos + (idx * targetInterArrivalMicros * 1_000L);

                futures.add(vtExecutor.submit(() -> {
                    long waitNanos = scheduledArrivalNanos - System.nanoTime();
                    if (waitNanos > 0) {
                        LockSupport.parkNanos(waitNanos);
                    }

                    singleWorkerBottleneck.acquire();
                    try {
                        long serviceStartNanos = System.nanoTime();
                        boolean isStallWindow = (idx >= 1_000 && idx < 1_008);
                        String accountId = isStallWindow ? ("acc-" + idx + "-stall") : ("acc-" + idx);
                        var ctx = new RequestContext(
                                "corr-co-" + idx,
                                "tenant-co",
                                "idem-co-" + runId + "-" + idx,
                                Instant.now()
                        );
                        var cmd = new TransactionCommand(
                                accountId, "merch-1", new BigDecimal("42.00"), "USD", "US-EAST", "fp-ok", Map.of()
                        );
                        return RequestContextHolder.callWith(ctx, () -> {
                            TransactionReceipt receipt = ingestionUseCase.processTransaction(cmd);
                            long nowNanos = System.nanoTime();
                            long serviceMicros = Math.max(1L, (nowNanos - serviceStartNanos) / 1_000L);
                            long endToEndMicros = Math.max(1L, (nowNanos - scheduledArrivalNanos) / 1_000L);
                            closedLoopRaw.recordValue(serviceMicros);
                            openLoopTrue.recordValue(endToEndMicros);
                            return receipt;
                        });
                    } finally {
                        singleWorkerBottleneck.release();
                    }
                }));
            }
            for (Future<TransactionReceipt> f : futures) {
                BLACKHOLE = f.get();
            }
        }

        // Apply Gil Tene's HdrHistogram Coordinated-Omission mathematical correction to the naive closed-loop recording
        Histogram coCorrected = closedLoopRaw.copyCorrectedForCoordinatedOmission(targetInterArrivalMicros * 4);

        log.info("=== HDRHISTOGRAM TAIL-LATENCY SPECTRUM (Closed-Loop Fallacy vs. Open-Loop Reality) ===");
        log.info("Metric   | Naive Closed-Loop (ms) | CO-Corrected Hdr (ms) | True Open-Loop Arrival (ms)");
        for (double pct : new double[]{50.0, 95.0, 99.0, 99.9, 99.99}) {
            log.info(String.format("P%-7.2f | %22.3f | %21.3f | %27.3f",
                    pct,
                    closedLoopRaw.getValueAtPercentile(pct) / 1_000.0,
                    coCorrected.getValueAtPercentile(pct) / 1_000.0,
                    openLoopTrue.getValueAtPercentile(pct) / 1_000.0));
        }
        log.info(String.format("MAX      | %22.3f | %21.3f | %27.3f",
                closedLoopRaw.getMaxValue() / 1_000.0,
                coCorrected.getMaxValue() / 1_000.0,
                openLoopTrue.getMaxValue() / 1_000.0));

        // Naive closed-loop hides the queueing backlog behind the 8 stalled requests (only 8/2000 = 0.4% stalled, so P99 looks < 5ms!),
        // whereas True Open-Loop & CO-Corrected histograms expose the real queueing tail spike at P99 / P99.9!
        assertThat(closedLoopRaw.getTotalCount()).isEqualTo(totalRequests);
        assertThat(openLoopTrue.getValueAtPercentile(99.0))
                .as("True open-loop P99 captures queueing delay hidden by closed-loop Coordinated Omission")
                .isGreaterThan(closedLoopRaw.getValueAtPercentile(99.0));
        assertThat(coCorrected.getValueAtPercentile(99.9))
                .isGreaterThan(closedLoopRaw.getValueAtPercentile(99.0));
    }

    @Test
    void microbenchmarksScopedValueVsInheritableThreadLocalAndJackson3RecordThroughput() throws Exception {
        int warmupOps = 2_000;
        int measuredOps = 10_000;
        JsonMapper mapper = JsonMapper.builder().build();

        RequestContext sampleCtx = new RequestContext("corr-micro-1", "tenant-micro", "idem-micro-1", Instant.now());
        TransactionCommand sampleCmd = new TransactionCommand(
                "acc-900", "merch-900", new BigDecimal("199.95"), "USD", "US-EAST", "fp-123", Map.of("k", "v")
        );

        InheritableThreadLocal<Map<String, String>> legacyMdcMap = new InheritableThreadLocal<>();
        legacyMdcMap.set(Map.of(
                "correlationId", sampleCtx.correlationId(),
                "tenantId", sampleCtx.tenantId(),
                "idempotencyKey", sampleCtx.idempotencyKey(),
                "region", "US-EAST"
        ));

        // 1. Warmup C2 compiler
        for (int i = 0; i < warmupOps; i++) {
            final int wi = i;
            RequestContextHolder.runWith(sampleCtx, () -> BLACKHOLE = RequestContextHolder.current().correlationId());
            String json = mapper.writeValueAsString(sampleCmd);
            BLACKHOLE = mapper.readValue(json, TransactionCommand.class);
            BLACKHOLE = wi;
        }

        // 2. Measure ScopedValue read + lexical bind cost
        long svStart = System.nanoTime();
        for (int i = 0; i < measuredOps; i++) {
            RequestContextHolder.runWith(sampleCtx, () -> {
                BLACKHOLE = RequestContextHolder.current().tenantId();
            });
        }
        double scopedValueNsPerOp = (double) (System.nanoTime() - svStart) / measuredOps;

        // 3. Measure InheritableThreadLocal HashMap defensive-copy cost per child context
        long tlStart = System.nanoTime();
        for (int i = 0; i < measuredOps; i++) {
            Map<String, String> copiedChildMap = Map.copyOf(legacyMdcMap.get());
            legacyMdcMap.set(copiedChildMap);
            BLACKHOLE = legacyMdcMap.get().get("tenantId");
        }
        double threadLocalCopyNsPerOp = (double) (System.nanoTime() - tlStart) / measuredOps;
        legacyMdcMap.remove();

        // 4. Measure Jackson 3 record serialize + deserialize round-trip cost
        long jacksonStart = System.nanoTime();
        for (int i = 0; i < measuredOps; i++) {
            String json = mapper.writeValueAsString(sampleCmd);
            BLACKHOLE = mapper.readValue(json, TransactionCommand.class);
        }
        long jacksonElapsedNanos = Math.max(1L, System.nanoTime() - jacksonStart);
        double jacksonRoundTripMicros = (jacksonElapsedNanos / 1_000.0) / measuredOps;
        long jacksonOpsPerSec = (measuredOps * 1_000_000_000L) / jacksonElapsedNanos;

        log.info("=== JAVA 25 & JACKSON 3 MICROBENCHMARK (JIT-Warmed, {} Ops) ===", measuredOps);
        log.info("ScopedValue bind + read       : {} ns/op", String.format("%.1f", scopedValueNsPerOp));
        log.info("InheritableThreadLocal clone  : {} ns/op", String.format("%.1f", threadLocalCopyNsPerOp));
        log.info("Jackson 3 Record Round-Trip   : {} µs/op ({} round-trips/sec)",
                String.format("%.3f", jacksonRoundTripMicros), jacksonOpsPerSec);

        assertThat(BLACKHOLE).isNotNull();
        assertThat(jacksonOpsPerSec).isGreaterThan(5_000L);
    }
}
