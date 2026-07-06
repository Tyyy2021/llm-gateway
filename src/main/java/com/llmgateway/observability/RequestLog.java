package com.llmgateway.observability;

import java.time.Instant;

public record RequestLog(
        String requestId,
        String keyId,
        String tenant,
        String model,
        String provider,
        String cacheStatus,
        int status,
        int inputTokens,
        int outputTokens,
        double costUsd,
        double savedUsd,
        long latencyMillis,
        Instant createdAt
) {
}
