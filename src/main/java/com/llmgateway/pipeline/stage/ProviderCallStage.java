package com.llmgateway.pipeline.stage;

import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import com.llmgateway.resilience.ResilientCaller;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(Ordered.LOWEST_PRECEDENCE)
public class ProviderCallStage implements GatewayStage {

    private final ResilientCaller resilientCaller;

    public ProviderCallStage(ResilientCaller resilientCaller) {
        this.resilientCaller = resilientCaller;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return resilientCaller.call(context)
                .map(body -> {
                    context.providerBackedResponse(true);
                    return GatewayResponse.ok(body);
                });
    }
}
