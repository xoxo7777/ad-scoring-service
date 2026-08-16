package com.jackswn.adscoring.controller;

import com.jackswn.adscoring.domain.AdCandidate;
import com.jackswn.adscoring.domain.AdStats;
import com.jackswn.adscoring.domain.ScoringRequest;
import com.jackswn.adscoring.domain.ScoringResult;
import com.jackswn.adscoring.service.AdScoringService;
import com.jackswn.adscoring.service.FrequencyCappingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;

/**
 * Reactive REST controller for ad scoring.
 *
 * POST /api/v1/ads/score         – score a set of candidates for a request
 * GET  /api/v1/ads/{adId}/stats  – return aggregate event stats from Redis
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/ads")
@RequiredArgsConstructor
public class AdScoringController {

    private final AdScoringService scoringService;
    private final FrequencyCappingService frequencyCappingService;
    private final ReactiveStringRedisTemplate redisTemplate;

    @PostMapping(value = "/score",
            consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ScoringResult> scoreAds(@RequestBody ScoreRequest body) {
        log.debug("Received scoring request: {}", body.request().requestId());
        return scoringService.scoreAds(body.request(), body.candidates())
                .flatMap(result -> recordImpressions(body.request().userId(), result));
    }

    @GetMapping(value = "/{adId}/stats", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<AdStats> getAdStats(@PathVariable String adId) {
        log.debug("Fetching stats for adId={}", adId);

        Mono<Long> impressions = getLongValue("stats:" + adId + ":IMPRESSION");
        Mono<Long> clicks      = getLongValue("stats:" + adId + ":CLICK");
        Mono<Long> conversions = getLongValue("stats:" + adId + ":CONVERSION");

        return Mono.zip(impressions, clicks, conversions)
                .map(t -> {
                    long imp  = t.getT1();
                    long clk  = t.getT2();
                    long conv = t.getT3();
                    double ctr  = imp > 0 ? (double) clk / imp  : 0.0;
                    double cvr  = clk > 0 ? (double) conv / clk : 0.0;
                    return new AdStats(adId, imp, clk, conv, ctr, cvr, Instant.now());
                });
    }

    private Mono<Long> getLongValue(String key) {
        return redisTemplate.opsForValue()
                .get(key)
                .map(Long::parseLong)
                .defaultIfEmpty(0L);
    }

    /**
     * Reactively records an impression for each ranked ad returned to the caller.
     * This fires-and-forgets the Redis increments — the result is returned to
     * the caller immediately while the counters are updated in the background.
     */
    private Mono<ScoringResult> recordImpressions(String userId, ScoringResult result) {
        return Flux.fromIterable(result.rankedAds())
                .flatMap(ranked -> frequencyCappingService.recordImpression(userId, ranked.adId()))
                .then(Mono.just(result));
    }

    /**
     * Request envelope for the score endpoint.
     */
    public record ScoreRequest(
            ScoringRequest request,
            List<AdCandidate> candidates
    ) {}
}
