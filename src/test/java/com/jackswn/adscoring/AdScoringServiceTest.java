package com.jackswn.adscoring;

import com.jackswn.adscoring.domain.*;
import com.jackswn.adscoring.metrics.AdScoringMetrics;
import com.jackswn.adscoring.service.AbTestingService;
import com.jackswn.adscoring.service.AdScoringService;
import com.jackswn.adscoring.service.FrequencyCappingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AdScoringServiceTest {

    @Mock
    private FrequencyCappingService frequencyCappingService;

    @Mock
    private AbTestingService abTestingService;

    @Mock
    private AdScoringMetrics metrics;

    private AdScoringService scoringService;

    @BeforeEach
    void setUp() {
        scoringService = new AdScoringService(frequencyCappingService, abTestingService, metrics);
    }

    // ---- helpers ----

    private ScoringRequest buildRequest(String requestId, List<String> keywords) {
        return new ScoringRequest(requestId, "user-hash-abc", keywords, "MOBILE_FEED", "MOBILE", Instant.now());
    }

    private AdCandidate buildCandidate(String adId, List<String> keywords, double bid) {
        return new AdCandidate(adId, "adv-1", keywords, "MOBILE_FEED", "MOBILE", BigDecimal.valueOf(bid));
    }

    // ---- scoring pipeline tests ----

    @Nested
    @DisplayName("Scoring pipeline")
    class ScoringPipeline {

        @Test
        @DisplayName("returns ranked ads sorted by descending score")
        void scoredAdsAreSortedByScore() {
            ScoringRequest request = buildRequest("req-001", List.of("sports", "shoes"));
            List<AdCandidate> candidates = List.of(
                    buildCandidate("ad-low",  List.of("electronics"),          1.0),
                    buildCandidate("ad-high", List.of("sports", "shoes", "running"), 80.0),
                    buildCandidate("ad-mid",  List.of("sports"),               40.0)
            );

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-001")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> {
                        assertThat(result.requestId()).isEqualTo("req-001");
                        assertThat(result.rankedAds()).hasSize(3);

                        // Verify ranks are assigned in order
                        assertThat(result.rankedAds().get(0).rank()).isEqualTo(1);
                        assertThat(result.rankedAds().get(1).rank()).isEqualTo(2);
                        assertThat(result.rankedAds().get(2).rank()).isEqualTo(3);

                        // Best match has highest score
                        double topScore  = result.rankedAds().get(0).score();
                        double midScore  = result.rankedAds().get(1).score();
                        double lastScore = result.rankedAds().get(2).score();
                        assertThat(topScore).isGreaterThanOrEqualTo(midScore);
                        assertThat(midScore).isGreaterThanOrEqualTo(lastScore);
                    })
                    .verifyComplete();
        }

        @Test
        @DisplayName("returns empty ranked list when no candidates supplied")
        void emptyCandidatesReturnsEmptyResult() {
            ScoringRequest request = buildRequest("req-002", List.of("sports"));

            when(abTestingService.getModelVersion("req-002")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, List.of()))
                    .assertNext(result -> {
                        assertThat(result.requestId()).isEqualTo("req-002");
                        assertThat(result.rankedAds()).isEmpty();
                    })
                    .verifyComplete();
        }

        @Test
        @DisplayName("limits output to top 10 candidates")
        void limitsToTopN() {
            ScoringRequest request = buildRequest("req-top-n", List.of("tech"));
            List<AdCandidate> candidates = java.util.stream.IntStream.rangeClosed(1, 20)
                    .mapToObj(i -> buildCandidate("ad-" + i, List.of("tech"), i * 5.0))
                    .toList();

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-top-n")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> assertThat(result.rankedAds()).hasSize(10))
                    .verifyComplete();
        }

        @Test
        @DisplayName("records metrics after scoring")
        void recordsMetricsOnSuccess() {
            ScoringRequest request = buildRequest("req-metrics", List.of("fashion"));
            List<AdCandidate> candidates = List.of(buildCandidate("ad-1", List.of("fashion"), 10.0));

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-metrics")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> assertThat(result.modelVersion()).isEqualTo("model-v2-A"))
                    .verifyComplete();

            verify(metrics).recordScoredRequest(eq("model-v2-A"), anyLong());
        }
    }

    // ---- frequency cap tests ----

    @Nested
    @DisplayName("Frequency capping")
    class FrequencyCapping {

        @Test
        @DisplayName("excludes ads where user has exceeded impression cap")
        void cappedAdIsFiltered() {
            ScoringRequest request = buildRequest("req-cap", List.of("sports"));
            List<AdCandidate> candidates = List.of(
                    buildCandidate("ad-capped",   List.of("sports"), 50.0),
                    buildCandidate("ad-allowed",  List.of("sports"), 50.0)
            );

            when(frequencyCappingService.isAllowed("user-hash-abc", "ad-capped")).thenReturn(Mono.just(false));
            when(frequencyCappingService.isAllowed("user-hash-abc", "ad-allowed")).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-cap")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> {
                        assertThat(result.rankedAds()).hasSize(1);
                        assertThat(result.rankedAds().get(0).adId()).isEqualTo("ad-allowed");
                    })
                    .verifyComplete();
        }

        @Test
        @DisplayName("returns empty result when all candidates are capped")
        void allCappedReturnsEmpty() {
            ScoringRequest request = buildRequest("req-all-capped", List.of("sports"));
            List<AdCandidate> candidates = List.of(
                    buildCandidate("ad-1", List.of("sports"), 50.0),
                    buildCandidate("ad-2", List.of("sports"), 40.0)
            );

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(false));
            when(abTestingService.getModelVersion("req-all-capped")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> assertThat(result.rankedAds()).isEmpty())
                    .verifyComplete();
        }
    }

    // ---- A/B testing tests ----

    @Nested
    @DisplayName("A/B model selection")
    class AbModelSelection {

        @Test
        @DisplayName("uses model-v2-A when abTestingService returns variant A")
        void usesModelA() {
            ScoringRequest request = buildRequest("req-model-a", List.of("tech"));
            List<AdCandidate> candidates = List.of(buildCandidate("ad-1", List.of("tech"), 20.0));

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-model-a")).thenReturn("model-v2-A");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> {
                        assertThat(result.modelVersion()).isEqualTo("model-v2-A");
                        assertThat(result.rankedAds().get(0).reason()).contains("[balanced]");
                    })
                    .verifyComplete();
        }

        @Test
        @DisplayName("uses model-v2-B when abTestingService returns variant B")
        void usesModelB() {
            ScoringRequest request = buildRequest("req-model-b", List.of("tech"));
            List<AdCandidate> candidates = List.of(buildCandidate("ad-1", List.of("tech"), 20.0));

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-model-b")).thenReturn("model-v2-B");

            StepVerifier.create(scoringService.scoreAds(request, candidates))
                    .assertNext(result -> {
                        assertThat(result.modelVersion()).isEqualTo("model-v2-B");
                        assertThat(result.rankedAds().get(0).reason()).contains("[bid-weighted]");
                    })
                    .verifyComplete();
        }

        @Test
        @DisplayName("variant B assigns higher weight to bid than variant A")
        void variantBProducesHigherBidWeight() {
            // ad-high-bid has a very high bid; ad-high-ctx has perfect keyword match
            ScoringRequest request = buildRequest("req-ab-compare", List.of("sports", "shoes", "running", "trail"));
            AdCandidate highBid = buildCandidate("ad-high-bid",  List.of("unrelated"), 100.0);
            AdCandidate highCtx = buildCandidate("ad-high-ctx",  List.of("sports", "shoes", "running", "trail"), 1.0);

            when(frequencyCappingService.isAllowed(anyString(), anyString())).thenReturn(Mono.just(true));
            when(abTestingService.getModelVersion("req-ab-compare")).thenReturn("model-v2-B");

            // In variant B (bid weight 0.5) the high-bid ad should outperform the context match ad
            StepVerifier.create(scoringService.scoreAds(request, List.of(highBid, highCtx)))
                    .assertNext(result -> {
                        // In variant B, ad-high-bid wins because bid contributes 0.5 of score
                        // while context match only contributes 0.3 — and 100.0 bid normalised
                        // to 1.0 dominates 1.0 bid normalised to 0.01
                        assertThat(result.rankedAds().get(0).adId()).isEqualTo("ad-high-bid");
                    })
                    .verifyComplete();
        }
    }
}
