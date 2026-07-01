package com.llmgateway.pipeline;

import reactor.core.publisher.Mono;

public interface GatewayStage {

    Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain);
}
