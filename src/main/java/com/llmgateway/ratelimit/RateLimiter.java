package com.llmgateway.ratelimit;

import reactor.core.publisher.Mono;

public interface RateLimiter {

    Mono<RateLimitResult> tryAcquire(String bucketKey, int ratePerSecond, int burst, int permits);
}
