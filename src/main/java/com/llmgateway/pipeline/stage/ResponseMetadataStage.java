package com.llmgateway.pipeline.stage;

import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayResponseHeaderFactory;
import com.llmgateway.pipeline.GatewayStage;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(-100)
public class ResponseMetadataStage implements GatewayStage {

    private final GatewayResponseHeaderFactory headerFactory;

    public ResponseMetadataStage(GatewayResponseHeaderFactory headerFactory) {
        this.headerFactory = headerFactory;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return chain.next(context)
                .map(response -> {
                    headerFactory.apply(context, response.headers(), true);
                    return response;
                });
    }
}
