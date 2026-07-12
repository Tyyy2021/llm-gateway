package com.llmgateway.config;

import com.llmgateway.semantic.EmbeddingClient;
import com.llmgateway.semantic.InMemoryVectorStore;
import com.llmgateway.semantic.LocalLexicalEmbeddingClient;
import com.llmgateway.semantic.OpenAiCompatibleEmbeddingClient;
import com.llmgateway.semantic.SemanticDependencyGuard;
import com.llmgateway.semantic.SemanticEmbeddingTelemetry;
import com.llmgateway.semantic.VectorStore;
import com.llmgateway.semantic.redis.RedisStackVectorStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticAdapterConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestDependencies.class, SemanticAdapterConfiguration.class)
            .withPropertyValues(
                    "gateway.providers[0].name=test-provider",
                    "gateway.providers[0].base-url=http://localhost:9999");

    @Test
    void defaultsToLocalEmbeddingAndInMemoryStore() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(EmbeddingClient.class);
            assertThat(context.getBean(EmbeddingClient.class))
                    .isInstanceOf(LocalLexicalEmbeddingClient.class);
            assertThat(context).hasSingleBean(VectorStore.class);
            assertThat(context.getBean(VectorStore.class))
                    .isInstanceOf(InMemoryVectorStore.class);
        });
    }

    @Test
    void selectsOpenAiCompatibleEmbedding() {
        contextRunner
                .withPropertyValues(
                        "gateway.cache.semantic.embedding.type=openai-compatible",
                        "gateway.cache.semantic.embedding.provider=test-embedding",
                        "gateway.cache.semantic.embedding.base-url=http://localhost:9999/v1",
                        "gateway.cache.semantic.embedding.api-key=test",
                        "gateway.cache.semantic.embedding.model=test-model",
                        "gateway.cache.semantic.embedding.dimensions=2",
                        "gateway.cache.semantic.embedding.space-id=test-space")
                .run(context -> {
                    assertThat(context).hasSingleBean(EmbeddingClient.class);
                    assertThat(context.getBean(EmbeddingClient.class))
                            .isInstanceOf(OpenAiCompatibleEmbeddingClient.class);
                    assertThat(context).hasSingleBean(VectorStore.class);
                    assertThat(context.getBean(VectorStore.class))
                            .isInstanceOf(InMemoryVectorStore.class);
                });
    }

    @Test
    void validatesRemoteConfigurationBeforeConstructingAdapter() {
        contextRunner
                .withPropertyValues(
                        "gateway.cache.semantic.embedding.type=openai-compatible",
                        "gateway.cache.semantic.embedding.provider=test-embedding",
                        "gateway.cache.semantic.embedding.model=test-model",
                        "gateway.cache.semantic.embedding.dimensions=2",
                        "gateway.cache.semantic.embedding.space-id=test-space")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .rootCause()
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("Semantic embedding base-url is required");
                });
    }

    @Test
    void validatesBreakerDurationBeforeConstructingGuard() {
        contextRunner
                .withPropertyValues(
                        "gateway.cache.semantic.resilience.embedding.wait-duration-open=1ns")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .rootCause()
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage(
                                    "Semantic embedding circuit-breaker open wait must be at least 1ms");
                });
    }

    @Test
    void adaptersAreNotComponentScanned() {
        assertThat(LocalLexicalEmbeddingClient.class.isAnnotationPresent(Component.class)).isFalse();
        assertThat(InMemoryVectorStore.class.isAnnotationPresent(Component.class)).isFalse();
        assertThat(RedisStackVectorStore.class.isAnnotationPresent(Component.class)).isFalse();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(GatewayProperties.class)
    static class TestDependencies {

        @Bean
        WebClient.Builder webClientBuilder() {
            return WebClient.builder();
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        SemanticDependencyGuard semanticDependencyGuard(
                GatewayProperties properties,
                MeterRegistry meterRegistry,
                SemanticCacheConfigurationValidator validator) {
            return new SemanticDependencyGuard(properties, meterRegistry, validator);
        }

        @Bean
        SemanticEmbeddingTelemetry semanticEmbeddingTelemetry(MeterRegistry meterRegistry) {
            return new SemanticEmbeddingTelemetry(meterRegistry);
        }

        @Bean
        @Lazy
        SemanticCacheConfigurationValidator semanticCacheConfigurationValidator(
                GatewayProperties properties) {
            return new SemanticCacheConfigurationValidator(properties);
        }
    }
}
