package com.llmgateway.observability;

import java.time.Instant;

public record RequestLog(
        String requestId,
        String keyId,
        String tenant,
        String model,
        String provider,
        String cacheStatus,
        String semanticCacheStatus,
        String semanticBypassReason,
        String servedBy,
        boolean providerCallAttempted,
        boolean providerBackedResponse,
        String routedProvider,
        String actualUpstreamProvider,
        String pricingProvider,
        int status,
        int inputTokens,
        int outputTokens,
        double costUsd,
        double savedUsd,
        boolean savedCostEstimated,
        String costBasis,
        String costNotCalculatedReason,
        String semanticLookupResult,
        String semanticStoreResult,
        long latencyMillis,
        Instant createdAt
) {
}
