package com.llmgateway.semantic;

import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticEmbeddingTelemetryTest {

    @Test
    void recordsNativeEmbeddingTokensAndCost() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SemanticEmbeddingTelemetry telemetry = new SemanticEmbeddingTelemetry(registry);
        GatewayProperties.SemanticEmbedding properties = embeddingProperties();
        properties.setInputPer1k(0.0005);
        properties.setCurrency("CNY");

        telemetry.recordSuccess(
                properties,
                new EmbeddingResult(
                        new float[]{1.0f},
                        "bailian",
                        "text-embedding-v4",
                        1,
                        2_000L),
                Duration.ofMillis(10));

        assertThat(registry.find("gateway.semantic.embedding.tokens")
                .tags("provider", "bailian", "model", "text-embedding-v4")
                .counter().count()).isEqualTo(2_000);
        assertThat(registry.find("gateway.semantic.embedding.cost")
                .tags(
                        "provider", "bailian",
                        "model", "text-embedding-v4",
                        "currency", "CNY")
                .counter().count()).isEqualTo(0.001);
    }

    @Test
    void missingUsageDoesNotInventTokensOrCost() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SemanticEmbeddingTelemetry telemetry = new SemanticEmbeddingTelemetry(registry);
        GatewayProperties.SemanticEmbedding properties = embeddingProperties();
        properties.setInputPer1k(0.0005);
        properties.setCurrency("CNY");

        telemetry.recordSuccess(
                properties,
                new EmbeddingResult(
                        new float[]{1.0f},
                        "bailian",
                        "text-embedding-v4",
                        1,
                        null),
                Duration.ofMillis(10));

        assertThat(registry.find("gateway.semantic.embedding.tokens").counter()).isNull();
        assertThat(registry.find("gateway.semantic.embedding.cost").counter()).isNull();
        assertThat(registry.get("gateway.semantic.embedding.requests")
                .tags(
                        "provider", "bailian",
                        "model", "text-embedding-v4",
                        "outcome", "success")
                .counter().count()).isEqualTo(1);
    }

    @Test
    void publishesDurationPercentileHistogram() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AtomicReference<Boolean> publishesHistogram = new AtomicReference<>();
        registry.config().meterFilter(new MeterFilter() {
            @Override
            public DistributionStatisticConfig configure(
                    Meter.Id id,
                    DistributionStatisticConfig config) {
                if (id.getName().equals("gateway.semantic.embedding.duration")) {
                    publishesHistogram.set(config.isPublishingHistogram());
                }
                return config;
            }
        });
        SemanticEmbeddingTelemetry telemetry = new SemanticEmbeddingTelemetry(registry);
        GatewayProperties.SemanticEmbedding properties = embeddingProperties();

        telemetry.recordFailure(properties, "timeout", Duration.ofMillis(25));

        Timer timer = registry.get("gateway.semantic.embedding.duration")
                .tags(
                        "provider", "bailian",
                        "model", "text-embedding-v4",
                        "outcome", "timeout")
                .timer();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(publishesHistogram).hasValue(true);
    }

    private GatewayProperties.SemanticEmbedding embeddingProperties() {
        GatewayProperties.SemanticEmbedding properties = new GatewayProperties.SemanticEmbedding();
        properties.setProvider("bailian");
        properties.setModel("text-embedding-v4");
        properties.setDimensions(1);
        properties.setSpaceId("qwen-text-embedding-v4-1-test");
        return properties;
    }
}
