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
        long latencyMillis,
        Instant createdAt
) {
}
