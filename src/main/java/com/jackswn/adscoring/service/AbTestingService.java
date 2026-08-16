package com.jackswn.adscoring.service;

import org.springframework.stereotype.Service;

/**
 * Assigns each scoring request to an A/B test variant based on a stable
 * hash of the requestId.  This ensures a given request always maps to the
 * same model variant, making experiments reproducible.
 *
 * Variant A (model-v2-A): balanced scoring formula
 * Variant B (model-v2-B): bid-weighted scoring formula
 */
@Service
public class AbTestingService {

    private static final String MODEL_A = "model-v2-A";
    private static final String MODEL_B = "model-v2-B";

    /**
     * Returns the model version string for the given requestId.
     * Even hash → variant A, odd hash → variant B.
     */
    public String getModelVersion(String requestId) {
        int hash = Math.abs(requestId.hashCode());
        return (hash % 2 == 0) ? MODEL_A : MODEL_B;
    }

    public boolean isVariantB(String requestId) {
        return MODEL_B.equals(getModelVersion(requestId));
    }
}
