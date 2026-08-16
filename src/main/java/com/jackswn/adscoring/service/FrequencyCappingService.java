package com.jackswn.adscoring.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * Uses Redis to enforce per-(userId, adId) frequency caps.
 * An ad is capped once a user has seen it more than MAX_IMPRESSIONS times
 * within a 24-hour rolling window.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class FrequencyCappingService {

    private static final int MAX_IMPRESSIONS = 3;
    private static final Duration TTL = Duration.ofHours(24);

    private final ReactiveStringRedisTemplate redisTemplate;

    /**
     * Returns true if the ad is allowed (impression count <= cap), false if capped.
     */
    public Mono<Boolean> isAllowed(String userId, String adId) {
        String key = buildKey(userId, adId);
        return redisTemplate.opsForValue()
                .get(key)
                .map(val -> {
                    int count = Integer.parseInt(val);
                    return count <= MAX_IMPRESSIONS;
                })
                .defaultIfEmpty(true); // key not present → first impression → allowed
    }

    /**
     * Records an impression for (userId, adId) and refreshes the 24h TTL.
     * Returns the new impression count.
     */
    public Mono<Long> recordImpression(String userId, String adId) {
        String key = buildKey(userId, adId);
        return redisTemplate.opsForValue()
                .increment(key)
                .flatMap(count -> redisTemplate.expire(key, TTL)
                        .thenReturn(count));
    }

    /**
     * Returns the current impression count for (userId, adId), or 0 if none.
     */
    public Mono<Integer> getImpressionCount(String userId, String adId) {
        String key = buildKey(userId, adId);
        return redisTemplate.opsForValue()
                .get(key)
                .map(Integer::parseInt)
                .defaultIfEmpty(0);
    }

    private String buildKey(String userId, String adId) {
        return "freq:" + userId + ":" + adId;
    }
}
