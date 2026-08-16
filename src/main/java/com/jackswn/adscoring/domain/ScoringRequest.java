package com.jackswn.adscoring.domain;

import java.time.Instant;
import java.util.List;

public record ScoringRequest(
        String requestId,
        String userId,
        List<String> keywords,
        String placement,
        String deviceType,
        Instant timestamp
) {}
