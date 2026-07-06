package com.llmgateway.pipeline.stage;

import com.llmgateway.observability.GatewayTelemetry;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(-200)
public class ObservabilityStage implements GatewayStage {

    private final GatewayTelemetry telemetry;

    public ObservabilityStage(GatewayTelemetry telemetry) {
        this.telemetry = telemetry;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return chain.next(context)
                .doOnSuccess(response -> telemetry.recordNonStream(context, response, null))
                .doOnError(error -> telemetry.recordNonStream(context, telemetry.statusOf(error).value(), error));
    }
}
