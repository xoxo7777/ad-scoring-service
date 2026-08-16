package com.jackswn.adscoring.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jackswn.adscoring.domain.AdEvent;
import com.jackswn.adscoring.filter.BloomFilterDeduplication;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

/**
 * Publishes {@link AdEvent} objects to the "ad-events" Kafka topic.
 *
 * Events are first checked against an in-memory Bloom filter for
 * within-window deduplication before being sent.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AdEventProducer {

    private static final String TOPIC = "ad-events";

    private final KafkaSender<String, String> kafkaSender;
    private final ObjectMapper objectMapper;
    private final BloomFilterDeduplication bloomFilter;

    /**
     * Publishes an event reactively.
     * Returns true if the event was sent, false if it was deduplicated.
     */
    public Mono<Boolean> publish(AdEvent event) {
        if (bloomFilter.isDuplicate(event.eventId())) {
            log.debug("Duplicate event detected, skipping publish: {}", event.eventId());
            return Mono.just(false);
        }

        return Mono.fromCallable(() -> objectMapper.writeValueAsString(event))
                .flatMap(payload -> {
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>(TOPIC, event.adId(), payload);
                    SenderRecord<String, String, String> senderRecord =
                            SenderRecord.create(record, event.eventId());

                    return kafkaSender.send(Mono.just(senderRecord))
                            .next()
                            .doOnNext(result -> log.debug(
                                    "Published event {} to partition {} offset {}",
                                    event.eventId(),
                                    result.recordMetadata().partition(),
                                    result.recordMetadata().offset()))
                            .thenReturn(true);
                })
                .onErrorResume(ex -> {
                    log.error("Failed to publish event {}: {}", event.eventId(), ex.getMessage(), ex);
                    return Mono.just(false);
                });
    }
}
