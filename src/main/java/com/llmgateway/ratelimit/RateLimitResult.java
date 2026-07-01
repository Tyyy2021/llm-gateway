package com.llmgateway.ratelimit;

public record RateLimitResult(boolean allowed, long retryAfterMillis, long remaining) {
}
