package com.jackswn.adscoring.filter;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * In-memory Guava {@link BloomFilter} that deduplicates {@link com.jackswn.adscoring.domain.AdEvent}
 * event IDs within a 1-minute rolling window.
 *
 * The filter is reset every 60 seconds so that it does not grow unbounded
 * and the false-positive rate stays low.  The trade-off is that events
 * submitted close to a reset boundary may be seen as new – this is
 * intentional and acceptable for an at-most-once dedup guarantee within
 * the window.
 */
@Slf4j
@Component
public class BloomFilterDeduplication {

    private static final int EXPECTED_INSERTIONS = 100_000;
    private static final double FALSE_POSITIVE_RATE = 0.01;
    private static final long WINDOW_SECONDS = 60;

    private final AtomicReference<BloomFilter<String>> currentFilter;
    private final ScheduledExecutorService scheduler;

    public BloomFilterDeduplication() {
        currentFilter = new AtomicReference<>(createNewFilter());
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "bloom-filter-reset");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(
                this::resetFilter,
                WINDOW_SECONDS,
                WINDOW_SECONDS,
                TimeUnit.SECONDS
        );
        log.info("BloomFilterDeduplication initialized (window={}s, fpp={})",
                WINDOW_SECONDS, FALSE_POSITIVE_RATE);
    }

    /**
     * Returns true if the eventId has probably already been seen in the
     * current 1-minute window (duplicate), false if it is new.
     *
     * If new, the eventId is inserted into the filter.
     */
    public boolean isDuplicate(String eventId) {
        BloomFilter<String> filter = currentFilter.get();
        // put() returns false if element was already present (probable member)
        boolean isNew = filter.put(eventId);
        return !isNew;
    }

    private void resetFilter() {
        log.debug("Resetting BloomFilter deduplication window");
        currentFilter.set(createNewFilter());
    }

    private BloomFilter<String> createNewFilter() {
        return BloomFilter.create(
                Funnels.stringFunnel(StandardCharsets.UTF_8),
                EXPECTED_INSERTIONS,
                FALSE_POSITIVE_RATE
        );
    }

    /** Exposed for testing – returns approximate count of inserted elements. */
    public long approximateElementCount() {
        return currentFilter.get().approximateElementCount();
    }
}
