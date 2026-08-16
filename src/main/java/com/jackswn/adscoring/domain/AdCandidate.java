package com.jackswn.adscoring.domain;

import java.math.BigDecimal;
import java.util.List;

public record AdCandidate(
        String adId,
        String advertiserId,
        List<String> keywords,
        String placement,
        String deviceType,
        BigDecimal baseBid
) {}
