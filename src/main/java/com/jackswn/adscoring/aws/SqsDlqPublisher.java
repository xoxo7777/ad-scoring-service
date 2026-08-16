package com.jackswn.adscoring.aws;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.Map;

@Slf4j
@Component
public class SqsDlqPublisher {

    private static final String DATA_TYPE_STRING = "String";

    private final SqsAsyncClient sqsAsyncClient;
    private final String dlqUrl;

    public SqsDlqPublisher(SqsAsyncClient sqsAsyncClient,
                           @Value("${aws.sqs.dlq-url}") String dlqUrl) {
        this.sqsAsyncClient = sqsAsyncClient;
        this.dlqUrl = dlqUrl;
    }

    /**
     * Publishes a failed event to the AWS SQS Dead Letter Queue.
     * Fail-open: logs on error and returns Mono.empty() so the caller's pipeline
     * is never blocked by an AWS connectivity issue.
     *
     * @param eventId       unique identifier of the ad event
     * @param payload       original JSON payload
     * @param failureReason human-readable description of why the event failed
     * @return Mono that completes empty on success or on error (fail-open)
     */
    public Mono<Void> publishToSqs(String eventId, String payload, String failureReason) {
        SendMessageRequest request = SendMessageRequest.builder()
                .queueUrl(dlqUrl)
                .messageBody(payload)
                .messageAttributes(Map.of(
                        "eventId", MessageAttributeValue.builder()
                                .dataType(DATA_TYPE_STRING)
                                .stringValue(eventId)
                                .build(),
                        "failureReason", MessageAttributeValue.builder()
                                .dataType(DATA_TYPE_STRING)
                                .stringValue(failureReason)
                                .build()
                ))
                .build();

        return Mono.fromFuture(() -> sqsAsyncClient.sendMessage(request))
                .doOnSuccess(response -> log.debug(
                        "Published event {} to SQS DLQ, messageId={}", eventId, response.messageId()))
                .onErrorResume(ex -> {
                    log.error("Failed to publish event {} to SQS DLQ: {}", eventId, ex.getMessage());
                    return Mono.empty();
                })
                .then();
    }
}
