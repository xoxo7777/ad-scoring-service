package com.jackswn.adscoring;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.jackswn.adscoring.controller.AdScoringController;
import com.jackswn.adscoring.domain.*;
import com.jackswn.adscoring.service.AdScoringService;
import com.jackswn.adscoring.service.FrequencyCappingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AdScoringControllerTest {

    @Mock
    private AdScoringService scoringService;

    @Mock
    private FrequencyCappingService frequencyCappingService;

    @Mock
    private ReactiveStringRedisTemplate redisTemplate;

    @Mock
    private ReactiveValueOperations<String, String> valueOps;

    private WebTestClient webTestClient;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        AdScoringController controller = new AdScoringController(scoringService, frequencyCappingService, redisTemplate);
        webTestClient = WebTestClient.bindToController(controller).build();
    }

    // ---- POST /api/v1/ads/score ----

    @Test
    @DisplayName("POST /api/v1/ads/score returns 200 with ScoringResult")
    void scoreEndpointReturns200() throws Exception {
        ScoringRequest request = new ScoringRequest(
                "req-ctrl-001", "user-hash-abc",
                List.of("sports", "shoes"), "MOBILE_FEED", "MOBILE", Instant.now());

        List<AdCandidate> candidates = List.of(
                new AdCandidate("ad-1", "adv-1", List.of("sports"), "MOBILE_FEED", "MOBILE", BigDecimal.valueOf(50)));

        ScoringResult expectedResult = new ScoringResult(
                "req-ctrl-001",
                List.of(new RankedAd("ad-1", 0.72, 1, "ctx=0.50 bid=0.50 quality=0.44 [balanced]")),
                12L,
                "model-v2-A");

        when(scoringService.scoreAds(any(ScoringRequest.class), anyList()))
                .thenReturn(Mono.just(expectedResult));
        // recordImpression called for each ranked ad
        when(frequencyCappingService.recordImpression(anyString(), anyString()))
                .thenReturn(Mono.just(1L));

        AdScoringController.ScoreRequest body = new AdScoringController.ScoreRequest(request, candidates);

        webTestClient.post()
                .uri("/api/v1/ads/score")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(objectMapper.writeValueAsString(body))
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody(ScoringResult.class)
                .consumeWith(response -> {
                    ScoringResult result = response.getResponseBody();
                    assertThat(result).isNotNull();
                    assertThat(result.requestId()).isEqualTo("req-ctrl-001");
                    assertThat(result.modelVersion()).isEqualTo("model-v2-A");
                    assertThat(result.rankedAds()).hasSize(1);
                    assertThat(result.rankedAds().get(0).adId()).isEqualTo("ad-1");
                });
    }

    @Test
    @DisplayName("POST /api/v1/ads/score returns empty rankedAds when no candidates")
    void scoreEndpointWithEmptyCandidates() throws Exception {
        ScoringRequest request = new ScoringRequest(
                "req-ctrl-002", "user-hash-xyz",
                List.of("tech"), "DESKTOP_SIDEBAR", "DESKTOP", Instant.now());

        ScoringResult emptyResult = new ScoringResult("req-ctrl-002", List.of(), 5L, "model-v2-B");

        when(scoringService.scoreAds(any(ScoringRequest.class), anyList()))
                .thenReturn(Mono.just(emptyResult));
        // no ranked ads → recordImpression never called, no stub needed

        AdScoringController.ScoreRequest body = new AdScoringController.ScoreRequest(request, List.of());

        webTestClient.post()
                .uri("/api/v1/ads/score")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(objectMapper.writeValueAsString(body))
                .exchange()
                .expectStatus().isOk()
                .expectBody(ScoringResult.class)
                .consumeWith(response -> {
                    ScoringResult result = response.getResponseBody();
                    assertThat(result).isNotNull();
                    assertThat(result.rankedAds()).isEmpty();
                    assertThat(result.modelVersion()).isEqualTo("model-v2-B");
                });
    }

    @Test
    @DisplayName("POST /api/v1/ads/score propagates service errors as 500")
    void scoreEndpointPropagatesErrors() throws Exception {
        when(scoringService.scoreAds(any(ScoringRequest.class), anyList()))
                .thenReturn(Mono.error(new RuntimeException("Redis unavailable")));

        ScoringRequest request = new ScoringRequest(
                "req-ctrl-err", "user-hash-abc",
                List.of("sports"), "MOBILE_FEED", "MOBILE", Instant.now());

        AdScoringController.ScoreRequest body = new AdScoringController.ScoreRequest(request, List.of());

        webTestClient.post()
                .uri("/api/v1/ads/score")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(objectMapper.writeValueAsString(body))
                .exchange()
                .expectStatus().is5xxServerError();
    }

    // ---- GET /api/v1/ads/{adId}/stats ----

    @Test
    @DisplayName("GET /api/v1/ads/{adId}/stats returns 200 with computed stats")
    void statsEndpointReturnsComputedRates() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("stats:ad-xyz:IMPRESSION")).thenReturn(Mono.just("100"));
        when(valueOps.get("stats:ad-xyz:CLICK")).thenReturn(Mono.just("10"));
        when(valueOps.get("stats:ad-xyz:CONVERSION")).thenReturn(Mono.just("2"));

        webTestClient.get()
                .uri("/api/v1/ads/ad-xyz/stats")
                .exchange()
                .expectStatus().isOk()
                .expectBody(AdStats.class)
                .consumeWith(response -> {
                    AdStats stats = response.getResponseBody();
                    assertThat(stats).isNotNull();
                    assertThat(stats.adId()).isEqualTo("ad-xyz");
                    assertThat(stats.impressions()).isEqualTo(100L);
                    assertThat(stats.clicks()).isEqualTo(10L);
                    assertThat(stats.conversions()).isEqualTo(2L);
                    assertThat(stats.clickThroughRate()).isEqualTo(0.1);
                    assertThat(stats.conversionRate()).isEqualTo(0.2);
                });
    }

    @Test
    @DisplayName("GET /api/v1/ads/{adId}/stats returns zeros for new ad with no events")
    void statsEndpointReturnsZerosForNewAd() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("stats:ad-new:IMPRESSION")).thenReturn(Mono.empty());
        when(valueOps.get("stats:ad-new:CLICK")).thenReturn(Mono.empty());
        when(valueOps.get("stats:ad-new:CONVERSION")).thenReturn(Mono.empty());

        webTestClient.get()
                .uri("/api/v1/ads/ad-new/stats")
                .exchange()
                .expectStatus().isOk()
                .expectBody(AdStats.class)
                .consumeWith(response -> {
                    AdStats stats = response.getResponseBody();
                    assertThat(stats).isNotNull();
                    assertThat(stats.impressions()).isZero();
                    assertThat(stats.clicks()).isZero();
                    assertThat(stats.conversions()).isZero();
                    assertThat(stats.clickThroughRate()).isZero();
                    assertThat(stats.conversionRate()).isZero();
                });
    }
}
