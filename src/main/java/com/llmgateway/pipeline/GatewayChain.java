package com.llmgateway.pipeline;

import reactor.core.publisher.Mono;

public interface GatewayChain {

    Mono<GatewayResponse> next(GatewayContext context);
}
