package com.llmgateway.pipeline.stage;

import com.llmgateway.auth.ApiKeyService;
import com.llmgateway.auth.BearerTokenExtractor;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(0)
public class AuthStage implements GatewayStage {

    private final ApiKeyService apiKeyService;
    private final BearerTokenExtractor bearerTokenExtractor;

    public AuthStage(ApiKeyService apiKeyService, BearerTokenExtractor bearerTokenExtractor) {
        this.apiKeyService = apiKeyService;
        this.bearerTokenExtractor = bearerTokenExtractor;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return apiKeyService.authenticate(bearerTokenExtractor.extract(context.requestHeaders()))
                .flatMap(apiKey -> {
                    context.apiKey(apiKey);
                    return chain.next(context);
                });
    }
}
