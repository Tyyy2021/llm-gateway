package com.llmgateway.pipeline;

import java.util.List;
import reactor.core.publisher.Mono;

class DefaultGatewayChain implements GatewayChain {

    private final List<GatewayStage> stages;
    private final int index;

    DefaultGatewayChain(List<GatewayStage> stages, int index) {
        this.stages = stages;
        this.index = index;
    }

    @Override
    public Mono<GatewayResponse> next(GatewayContext context) {
        if (index >= stages.size()) {
            return Mono.error(new IllegalStateException("Gateway pipeline has no terminal stage"));
        }
        GatewayStage stage = stages.get(index);
        return stage.handle(context, new DefaultGatewayChain(stages, index + 1));
    }
}
