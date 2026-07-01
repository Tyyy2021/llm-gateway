package com.llmgateway.pipeline;

import com.llmgateway.provider.ProviderRegistry;
import java.util.List;
import org.springframework.core.annotation.AnnotationAwareOrderComparator;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class GatewayPipeline {

    private final List<GatewayStage> stages;
    private final ProviderRegistry providerRegistry;

    public GatewayPipeline(List<GatewayStage> stages, ProviderRegistry providerRegistry) {
        this.stages = stages.stream()
                .sorted(AnnotationAwareOrderComparator.INSTANCE)
                .toList();
        this.providerRegistry = providerRegistry;
    }

    public Mono<GatewayResponse> handle(GatewayContext context) {
        return new DefaultGatewayChain(stages, 0).next(context);
    }

    public Mono<Object> models() {
        return providerRegistry.models();
    }
}
