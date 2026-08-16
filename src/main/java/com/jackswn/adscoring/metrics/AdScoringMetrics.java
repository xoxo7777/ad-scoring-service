package com.jackswn.adscoring.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Centralised Micrometer metrics for the ad scoring pipeline.
 *
 * Registered metrics:
 *   - scored_requests_total{model_version}   – counter
 *   - scoring_latency_seconds{model_version} – histogram (p50/p95/p99)
 *   - frequency_capped_total                 – counter (ads rejected by freq cap)
 *   - bloom_dedup_total                      – counter (events deduplicated)
 */
@Component
@RequiredArgsConstructor
public class AdScoringMetrics {

    private final MeterRegistry registry;

    // Per-model-version counters cached to avoid repeated registry lookup
    private final ConcurrentHashMap<String, Counter>  requestCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Timer>    latencyTimers   = new ConcurrentHashMap<>();

    private Counter frequencyCappedCounter;
    private Counter bloomDedupCounter;

    @PostConstruct
    public void init() {
        frequencyCappedCounter = Counter.builder("frequency_capped_total")
                .description("Number of ads excluded due to frequency capping")
                .register(registry);

        bloomDedupCounter = Counter.builder("bloom_dedup_total")
                .description("Number of events deduplicated by the Bloom filter")
                .register(registry);
    }

    /**
     * Record a completed scoring request.
     * @param modelVersion model-v2-A or model-v2-B
     * @param latencyMs    wall-clock processing time in milliseconds
     */
    public void recordScoredRequest(String modelVersion, long latencyMs) {
        getOrCreateRequestCounter(modelVersion).increment();
        getOrCreateLatencyTimer(modelVersion).record(Duration.ofMillis(latencyMs));
    }

    public void recordFrequencyCap() {
        frequencyCappedCounter.increment();
    }

    public void recordBloomDedup() {
        bloomDedupCounter.increment();
    }

    // ---- helpers ----

    private Counter getOrCreateRequestCounter(String modelVersion) {
        return requestCounters.computeIfAbsent(modelVersion, mv ->
                Counter.builder("scored_requests_total")
                        .description("Total number of scoring requests processed")
                        .tag("model_version", mv)
                        .register(registry));
    }

    private Timer getOrCreateLatencyTimer(String modelVersion) {
        return latencyTimers.computeIfAbsent(modelVersion, mv ->
                Timer.builder("scoring_latency")
                        .description("End-to-end scoring latency")
                        .tag("model_version", mv)
                        .publishPercentiles(0.50, 0.95, 0.99)
                        .publishPercentileHistogram()
                        .register(registry));
    }
}
