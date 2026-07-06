package com.llmgateway.semantic;

import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import reactor.core.publisher.Mono;

public interface SemanticCache {

    boolean isCacheable(GatewayContext context);

    Mono<SemanticCacheLookup> lookup(GatewayContext context);

    Mono<Void> store(GatewayContext context, GatewayResponse response);
}
