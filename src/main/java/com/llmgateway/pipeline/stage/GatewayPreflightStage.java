package com.llmgateway.pipeline.stage;

import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayPreflight;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(0)
public class GatewayPreflightStage implements GatewayStage {

    private final GatewayPreflight preflight;

    public GatewayPreflightStage(GatewayPreflight preflight) {
        this.preflight = preflight;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return preflight.prepare(context)
                .then(Mono.defer(() -> chain.next(context)));
    }
}
