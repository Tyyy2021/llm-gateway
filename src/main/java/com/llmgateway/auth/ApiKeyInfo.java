package com.llmgateway.auth;

public record ApiKeyInfo(
        String id,
        String tenant,
        int rateQps,
        int burst
) {
}
