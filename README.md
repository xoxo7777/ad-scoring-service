# Ad Scoring & Event Processing Service

A production-grade reactive microservice for real-time ad scoring, built with Java 17, Spring Boot 3 WebFlux, Kafka, and Redis.

## Architecture

```
HTTP Request
     │
     ▼
AdScoringController (WebFlux/Reactive)
     │
     ├──► AbTestingService       (assigns model variant A or B by requestId hash)
     │
     ├──► FrequencyCappingService (Redis: skip ads seen >3×/user in 24h)
     │
     ├──► AdScoringService       (composite scoring formula, top-10 ranking)
     │
     └──► AdScoringMetrics       (Micrometer counters + histograms → Prometheus)

Ad Events Flow:
     AdEventProducer
          │── BloomFilterDeduplication (in-memory, 1-min window)
          └──► Kafka topic: ad-events

     Kafka topic: ad-events-dlq
          └──► AdEventConsumer (logs + stores failed events in Redis sorted set)
```

### Scoring Formula

**Variant A (balanced):**
```
score = contextMatch(keywords) × 0.4
      + normalizedBid           × 0.3
      + qualityScore(adId)      × 0.3
```

**Variant B (bid-weighted — A/B test group):**
```
score = contextMatch(keywords) × 0.3
      + normalizedBid           × 0.5
      + qualityScore(adId)      × 0.2
```

- `contextMatch` = Jaccard similarity between ad keywords and request keywords (∈ [0, 1])
- `normalizedBid` = `min(baseBid, 100) / 100` (∈ [0, 1])
- `qualityScore`  = deterministic pseudo-random seeded by `adId` (∈ [0, 1])

### Frequency Capping

Redis key: `freq:{userId}:{adId}` → incremented on each impression with a 24-hour TTL.  
Ads with count > 3 are filtered from the candidate list before scoring.

### A/B Testing

Request variant is determined by `Math.abs(requestId.hashCode()) % 2`:
- Even → `model-v2-A` (balanced formula)
- Odd  → `model-v2-B` (bid-weighted formula)

The model version is included in `ScoringResult` and tagged on all Micrometer metrics.

### Privacy

`AdEvent.userId` stores only an anonymized hash — no raw PII is persisted or published to Kafka.

---

## Prerequisites

- Docker 24+ and Docker Compose v2
- JDK 17 (for local builds only)

---

## How to Run

### 1. Start all services

```bash
docker compose up --build -d
```

This starts:
| Service   | Port  | Description                  |
|-----------|-------|------------------------------|
| app       | 8080  | Ad Scoring Service           |
| redis     | 6379  | Redis                        |
| kafka     | 9092  | Kafka broker                 |
| zookeeper | 2181  | Kafka coordinator            |
| prometheus| 9090  | Prometheus metrics server    |

### 2. Check health

```bash
curl http://localhost:8080/actuator/health
```

### 3. Score ads

```bash
curl -s -X POST http://localhost:8080/api/v1/ads/score \
  -H "Content-Type: application/json" \
  -d '{
    "request": {
      "requestId": "req-001",
      "userId":    "user-hash-abc123",
      "keywords":  ["sports", "running", "shoes"],
      "placement": "MOBILE_FEED",
      "deviceType": "MOBILE",
      "timestamp": "2026-08-16T10:00:00Z"
    },
    "candidates": [
      {
        "adId": "ad-nike-001",
        "advertiserId": "adv-nike",
        "keywords": ["running", "shoes", "trail"],
        "placement": "MOBILE_FEED",
        "deviceType": "MOBILE",
        "baseBid": 45.00
      },
      {
        "adId": "ad-adidas-002",
        "advertiserId": "adv-adidas",
        "keywords": ["sports", "sneakers"],
        "placement": "MOBILE_FEED",
        "deviceType": "MOBILE",
        "baseBid": 60.00
      }
    ]
  }' | jq .
```

### 4. View ad stats

```bash
curl http://localhost:8080/api/v1/ads/ad-nike-001/stats | jq .
```

---

## How to View Metrics in Prometheus

1. Open Prometheus UI: http://localhost:9090

2. Useful queries:

| What to measure | PromQL |
|---|---|
| Total scored requests by model | `scored_requests_total` |
| Scoring latency p99 | `histogram_quantile(0.99, rate(scoring_latency_seconds_bucket[5m]))` |
| Scoring latency p50 | `histogram_quantile(0.50, rate(scoring_latency_seconds_bucket[5m]))` |
| Frequency cap hits | `frequency_capped_total` |
| Bloom filter dedup rate | `rate(bloom_dedup_total[1m])` |
| JVM heap used | `jvm_memory_used_bytes{area="heap"}` |
| Requests per model variant | `rate(scored_requests_total[1m])` |

3. Raw Prometheus exposition:
```bash
curl http://localhost:8080/actuator/prometheus
```

---

## Running Tests

```bash
./gradlew test
```

Tests use:
- `StepVerifier` (reactor-test) for reactive pipeline assertions
- `WebTestClient` for controller integration tests
- Mockito for isolating Redis and Kafka dependencies

---

## Stopping

```bash
docker compose down -v
```

---

## Project Structure

```
src/
├── main/java/com/jackswn/adscoring/
│   ├── AdScoringApplication.java
│   ├── config/
│   │   ├── KafkaConfig.java          # Reactor Kafka sender + DLQ receiver beans
│   │   ├── MetricsConfig.java        # JVM metrics + ObjectMapper
│   │   └── RedisConfig.java          # Reactive Lettuce connection factory
│   ├── controller/
│   │   └── AdScoringController.java  # POST /score, GET /{adId}/stats
│   ├── domain/
│   │   ├── AdCandidate.java
│   │   ├── AdEvent.java
│   │   ├── AdStats.java
│   │   ├── RankedAd.java
│   │   ├── ScoringRequest.java
│   │   └── ScoringResult.java
│   ├── exception/
│   │   └── GlobalExceptionHandler.java
│   ├── filter/
│   │   └── BloomFilterDeduplication.java  # Guava BloomFilter, 1-min rolling window
│   ├── kafka/
│   │   ├── AdEventConsumer.java      # DLQ consumer with retry + Redis storage
│   │   └── AdEventProducer.java      # Reactive Kafka producer
│   ├── metrics/
│   │   └── AdScoringMetrics.java     # Micrometer counters + histograms
│   └── service/
│       ├── AbTestingService.java     # requestId-hash-based variant assignment
│       ├── AdScoringService.java     # Core reactive scoring pipeline
│       └── FrequencyCappingService.java  # Redis-backed impression cap
└── test/java/com/jackswn/adscoring/
    ├── AdScoringControllerTest.java  # WebTestClient tests
    └── AdScoringServiceTest.java     # StepVerifier tests
```
