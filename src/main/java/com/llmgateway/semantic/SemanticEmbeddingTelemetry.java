package com.llmgateway.semantic;

import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class SemanticEmbeddingTelemetry {

    private final MeterRegistry registry;

    public SemanticEmbeddingTelemetry(MeterRegistry registry) {
        this.registry = registry;
    }

    public void recordSuccess(
            GatewayProperties.SemanticEmbedding properties,
            EmbeddingResult result,
            Duration duration) {
        requestCounter(properties, "success").increment();
        durationTimer(properties, "success").record(duration);
        if (result.promptTokens() != null) {
            tokenCounter(properties).increment(result.promptTokens());
            if (properties.getInputPer1k() != null) {
                costCounter(properties).increment(
                        result.promptTokens() / 1000.0 * properties.getInputPer1k());
            }
        }
    }

    public void recordFailure(
            GatewayProperties.SemanticEmbedding properties,
            String outcome,
            Duration duration) {
        requestCounter(properties, outcome).increment();
        durationTimer(properties, outcome).record(duration);
    }

    private Counter requestCounter(
            GatewayProperties.SemanticEmbedding properties,
            String outcome) {
        return Counter.builder("gateway.semantic.embedding.requests")
                .tags(
                        "provider", properties.getProvider(),
                        "model", properties.getModel(),
                        "outcome", outcome)
                .register(registry);
    }

    private Timer durationTimer(
            GatewayProperties.SemanticEmbedding properties,
            String outcome) {
        return Timer.builder("gateway.semantic.embedding.duration")
                .publishPercentileHistogram()
                .tags(
                        "provider", properties.getProvider(),
                        "model", properties.getModel(),
                        "outcome", outcome)
                .register(registry);
    }

    private Counter tokenCounter(GatewayProperties.SemanticEmbedding properties) {
        return Counter.builder("gateway.semantic.embedding.tokens")
                .tags(
                        "provider", properties.getProvider(),
                        "model", properties.getModel())
                .register(registry);
    }

    private Counter costCounter(GatewayProperties.SemanticEmbedding properties) {
        return Counter.builder("gateway.semantic.embedding.cost")
                .tags(
                        "provider", properties.getProvider(),
                        "model", properties.getModel(),
                        "currency", properties.getCurrency())
                .register(registry);
    }
}
