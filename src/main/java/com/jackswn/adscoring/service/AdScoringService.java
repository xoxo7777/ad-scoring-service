package com.jackswn.adscoring.service;

import com.jackswn.adscoring.domain.AdCandidate;
import com.jackswn.adscoring.domain.RankedAd;
import com.jackswn.adscoring.domain.ScoringRequest;
import com.jackswn.adscoring.domain.ScoringResult;
import com.jackswn.adscoring.metrics.AdScoringMetrics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Core ad scoring service. Computes a composite score for each candidate ad
 * and returns top-N results, respecting per-user frequency caps.
 *
 * Scoring formula (variant A):
 *   score = contextMatch * 0.4 + normalizedBid * 0.3 + qualityScore * 0.3
 *
 * Scoring formula (variant B – higher bid weight):
 *   score = contextMatch * 0.3 + normalizedBid * 0.5 + qualityScore * 0.2
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AdScoringService {

    private static final int TOP_N = 10;
    private static final double MAX_BID = 100.0;

    private final FrequencyCappingService frequencyCappingService;
    private final AbTestingService abTestingService;
    private final AdScoringMetrics metrics;

    /**
     * Score a list of candidate ads for the given request.
     * Frequency-capped ads are excluded before ranking.
     */
    public Mono<ScoringResult> scoreAds(ScoringRequest request, List<AdCandidate> candidates) {
        long startTime = System.currentTimeMillis();
        String modelVersion = abTestingService.getModelVersion(request.requestId());

        return Flux.fromIterable(candidates)
                .filterWhen(candidate -> frequencyCappingService.isAllowed(request.userId(), candidate.adId()))
                .map(candidate -> scoreCandidate(candidate, request, modelVersion))
                .sort((a, b) -> Double.compare(b.score(), a.score()))
                .take(TOP_N)
                .collectList()
                .map(rankedList -> assignRanks(rankedList))
                .map(rankedAds -> {
                    long processingTimeMs = System.currentTimeMillis() - startTime;
                    metrics.recordScoredRequest(modelVersion, processingTimeMs);
                    return new ScoringResult(
                            request.requestId(),
                            rankedAds,
                            processingTimeMs,
                            modelVersion
                    );
                });
    }

    private RankedAd scoreCandidate(AdCandidate candidate, ScoringRequest request, String modelVersion) {
        double contextMatch = computeContextualMatch(candidate.keywords(), request.keywords());
        double normalizedBid = Math.min(candidate.baseBid().doubleValue(), MAX_BID) / MAX_BID;
        double qualityScore = computeQualityScore(candidate.adId());

        double score;
        String reason;
        if ("model-v2-B".equals(modelVersion)) {
            score = contextMatch * 0.3 + normalizedBid * 0.5 + qualityScore * 0.2;
            reason = String.format("ctx=%.2f bid=%.2f quality=%.2f [bid-weighted]",
                    contextMatch, normalizedBid, qualityScore);
        } else {
            score = contextMatch * 0.4 + normalizedBid * 0.3 + qualityScore * 0.3;
            reason = String.format("ctx=%.2f bid=%.2f quality=%.2f [balanced]",
                    contextMatch, normalizedBid, qualityScore);
        }

        return new RankedAd(candidate.adId(), score, 0, reason);
    }

    /**
     * Keyword overlap percentage: |intersection| / |union|  (Jaccard similarity).
     * Returns a value in [0.0, 1.0].
     */
    private double computeContextualMatch(List<String> adKeywords, List<String> requestKeywords) {
        if (adKeywords == null || adKeywords.isEmpty() || requestKeywords == null || requestKeywords.isEmpty()) {
            return 0.0;
        }
        long intersection = adKeywords.stream()
                .filter(kw -> requestKeywords.stream().anyMatch(kw::equalsIgnoreCase))
                .count();
        long union = (long) adKeywords.size() + requestKeywords.size() - intersection;
        return union == 0 ? 0.0 : (double) intersection / union;
    }

    /**
     * Deterministic quality score seeded by adId so it is consistent across calls.
     */
    private double computeQualityScore(String adId) {
        long seed = adId.chars().asLongStream().reduce(0L, (a, b) -> a * 31 + b);
        return new Random(seed).nextDouble();
    }

    private List<RankedAd> assignRanks(List<RankedAd> sorted) {
        AtomicInteger rank = new AtomicInteger(1);
        return sorted.stream()
                .map(ad -> new RankedAd(ad.adId(), ad.score(), rank.getAndIncrement(), ad.reason()))
                .toList();
    }
}
