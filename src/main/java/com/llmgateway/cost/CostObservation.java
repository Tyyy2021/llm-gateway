package com.llmgateway.cost;

import com.llmgateway.observability.CostBasis;

public record CostObservation(
        UsageRecord usage,
        String pricingProvider,
        String pricingModel,
        double costUsd,
        double savedUsd,
        boolean actualCostCalculated,
        boolean savedCostCalculated,
        boolean savedCostEstimated,
        CostBasis costBasis,
        String notCalculatedReason
) {
}
