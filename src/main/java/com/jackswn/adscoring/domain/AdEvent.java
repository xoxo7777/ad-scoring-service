package com.jackswn.adscoring.domain;

import java.time.Instant;

public record AdEvent(
        String eventId,
        String adId,
        String userId,
        EventType eventType,
        Instant timestamp
) {
    public enum EventType {
        IMPRESSION, CLICK, CONVERSION
    }
}
