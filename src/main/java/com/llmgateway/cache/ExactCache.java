package com.llmgateway.cache;

import com.llmgateway.api.dto.ChatRequest;
import reactor.core.publisher.Mono;

public interface ExactCache {

    boolean isCacheable(ChatRequest request);

    String keyOf(ChatRequest request);

    Mono<CacheLookup> lookup(ChatRequest request);

    Mono<Void> store(String key, Object response);
}
