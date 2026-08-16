package com.jackswn.adscoring.domain;

public record RankedAd(
        String adId,
        double score,
        int rank,
        String reason
) {}
