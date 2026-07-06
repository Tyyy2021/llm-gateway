package com.llmgateway.observability;

public record GatewayObservationSnapshot(
        String cacheStatus,
        SemanticCacheStatus semanticCacheStatus,
        String semanticBypassReason,
        ServedBy servedBy,
        boolean cacheServed,
        boolean providerCallAttempted,
        boolean providerBackedResponse,
        String routedProvider,
        String actualUpstreamProvider,
        String pricingProvider,
        String pricingModel,
        CostBasis costBasis,
        boolean savedCostEstimated
) {
}
