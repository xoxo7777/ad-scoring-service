package com.jackswn.adscoring.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jackswn.adscoring.aws.S3FailedEventArchiver;
import com.jackswn.adscoring.aws.SqsDlqPublisher;
import com.jackswn.adscoring.domain.AdEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Consumes messages from the "ad-events-dlq" (Dead Letter Queue) topic.
 *
 * Failed events are:
 *   1. Logged with structured context for observability
 *   2. Stored in Redis as a sorted set (score = epoch seconds) for
 *      operational inspection / replay tooling
 *
 * The consumer starts automatically on application startup.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AdEventConsumer {

    private static final String DLQ_TOPIC = "ad-events-dlq";
    private static final String REDIS_DLQ_KEY = "dlq:ad-events";
    private static final Duration DLQ_TTL = Duration.ofDays(7);

    private final KafkaReceiver<String, String> dlqReceiver;
    private final ObjectMapper objectMapper;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final SqsDlqPublisher sqsDlqPublisher;
    private final S3FailedEventArchiver s3Archiver;

    private final AtomicLong processedCount = new AtomicLong(0);
    private reactor.core.Disposable subscription;

    @PostConstruct
    public void startConsuming() {
        subscription = dlqReceiver.receive()
                .doOnNext(this::processRecord)
                .doOnError(ex -> log.error("DLQ consumer error", ex))
                .retryWhen(reactor.util.retry.Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(5))
                        .maxBackoff(Duration.ofMinutes(2)))
                .subscribe();
        log.info("DLQ consumer started on topic: {}", DLQ_TOPIC);
    }

    @PreDestroy
    public void stopConsuming() {
        if (subscription != null && !subscription.isDisposed()) {
            subscription.dispose();
        }
    }

    private void processRecord(ReceiverRecord<String, String> record) {
        String payload = record.value();
        long offset    = record.offset();
        int  partition = record.partition();

        log.warn("Processing DLQ record: topic={} partition={} offset={} key={}",
                DLQ_TOPIC, partition, offset, record.key());

        try {
            AdEvent event = objectMapper.readValue(payload, AdEvent.class);
            log.warn("Failed event details: eventId={} adId={} type={}",
                    event.eventId(), event.adId(), event.eventType());

            storeToDlqSet(event.eventId(), payload);

            sqsDlqPublisher.publishToSqs(event.eventId(), payload, "Kafka DLQ received")
                    .then(s3Archiver.archive(event.eventId(), payload))
                    .subscribe(
                            null,
                            err -> log.error("AWS forwarding failed for {}: {}", event.eventId(), err.getMessage())
                    );
        } catch (Exception ex) {
            log.error("Could not deserialize DLQ message at offset={}: {}", offset, ex.getMessage());
            storeToDlqSet("unknown-" + offset, payload);
        }

        processedCount.incrementAndGet();
        record.receiverOffset().acknowledge();
    }

    private void storeToDlqSet(String memberId, String payload) {
        double score = (double) System.currentTimeMillis() / 1000;
        redisTemplate.opsForZSet()
                .add(REDIS_DLQ_KEY, memberId + "|" + payload, score)
                .flatMap(added -> redisTemplate.expire(REDIS_DLQ_KEY, DLQ_TTL))
                .subscribe(
                        ok -> log.debug("Stored DLQ entry: {}", memberId),
                        err -> log.error("Failed to store DLQ entry in Redis: {}", err.getMessage())
                );
    }

    public long getProcessedCount() {
        return processedCount.get();
    }
}
