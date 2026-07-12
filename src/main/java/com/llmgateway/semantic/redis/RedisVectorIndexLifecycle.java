package com.llmgateway.semantic.redis;

import reactor.core.publisher.Mono;

@FunctionalInterface
public interface RedisVectorIndexLifecycle {
    Mono<Void> ensureReady();
}
