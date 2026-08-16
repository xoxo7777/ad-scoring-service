package com.jackswn.adscoring.domain;

import java.time.Instant;

public record AdStats(
        String adId,
        long impressions,
        long clicks,
        long conversions,
        double clickThroughRate,
        double conversionRate,
        Instant lastEventAt
) {}
