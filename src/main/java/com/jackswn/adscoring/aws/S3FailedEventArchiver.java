package com.jackswn.adscoring.aws;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

@Slf4j
@Component
public class S3FailedEventArchiver {

    private static final DateTimeFormatter DATE_PATH_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy/MM/dd");

    private final S3AsyncClient s3AsyncClient;
    private final String bucket;
    private final String prefix;

    public S3FailedEventArchiver(S3AsyncClient s3AsyncClient,
                                 @Value("${aws.s3.bucket}") String bucket,
                                 @Value("${aws.s3.prefix}") String prefix) {
        this.s3AsyncClient = s3AsyncClient;
        this.bucket = bucket;
        this.prefix = prefix;
    }

    /**
     * Archives a failed event payload to S3.
     * Key format: {prefix}{yyyy/MM/dd}/{eventId}.json
     * Fail-open: logs on error and returns Mono.empty() so the caller's pipeline
     * is never blocked by an AWS connectivity issue.
     *
     * @param eventId unique identifier of the ad event
     * @param payload original JSON payload
     * @return Mono that completes empty on success or on error (fail-open)
     */
    public Mono<Void> archive(String eventId, String payload) {
        String datePath = LocalDate.now().format(DATE_PATH_FORMATTER);
        String key = prefix + datePath + "/" + eventId + ".json";

        byte[] payloadBytes = payload.getBytes(StandardCharsets.UTF_8);

        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .contentType("application/json")
                .contentLength((long) payloadBytes.length)
                .build();

        return Mono.fromFuture(() -> s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(payloadBytes)))
                .doOnSuccess(response -> log.debug(
                        "Archived event {} to S3 at s3://{}/{}", eventId, bucket, key))
                .onErrorResume(ex -> {
                    log.error("Failed to archive event {} to S3 (bucket={}, key={}): {}",
                            eventId, bucket, key, ex.getMessage());
                    return Mono.empty();
                })
                .then();
    }
}
