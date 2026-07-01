package com.llmgateway.pipeline.stage;

import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(-100)
public class ResponseMetadataStage implements GatewayStage {

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return chain.next(context)
                .map(response -> {
                    response.headers().add("x-gateway-request-id", context.requestId());
                    response.headers().add("x-gateway-cache", context.cacheStatus());
                    context.upstreamProvider().ifPresent(provider ->
                            response.headers().add("x-gateway-provider", provider));
                    context.apiKey().ifPresent(apiKey ->
                            response.headers().add("x-gateway-key-id", apiKey.id()));
                    return response;
                });
    }
}
