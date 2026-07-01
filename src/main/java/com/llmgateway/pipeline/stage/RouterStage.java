package com.llmgateway.pipeline.stage;

import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import com.llmgateway.router.ProviderRouter;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(300)
public class RouterStage implements GatewayStage {

    private final ProviderRouter providerRouter;

    public RouterStage(ProviderRouter providerRouter) {
        this.providerRouter = providerRouter;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return providerRouter.route(context.request())
                .flatMap(decision -> {
                    context.routingDecision(decision);
                    return chain.next(context);
                });
    }
}
