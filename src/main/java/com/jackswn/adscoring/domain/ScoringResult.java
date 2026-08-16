package com.jackswn.adscoring.domain;

import java.util.List;

public record ScoringResult(
        String requestId,
        List<RankedAd> rankedAds,
        long processingTimeMs,
        String modelVersion
) {}
