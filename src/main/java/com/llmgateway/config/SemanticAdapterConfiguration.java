package com.llmgateway.config;

import com.llmgateway.semantic.EmbeddingClient;
import com.llmgateway.semantic.InMemoryVectorStore;
import com.llmgateway.semantic.LocalLexicalEmbeddingClient;
import com.llmgateway.semantic.OpenAiCompatibleEmbeddingClient;
import com.llmgateway.semantic.SemanticDependencyGuard;
import com.llmgateway.semantic.SemanticEmbeddingTelemetry;
import com.llmgateway.semantic.VectorStore;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.client.WebClient;

@Configuration(proxyBeanMethods = false)
public class SemanticAdapterConfiguration {

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.embedding",
            name = "type",
            havingValue = "local-lexical",
            matchIfMissing = true)
    EmbeddingClient localEmbeddingClient(GatewayProperties properties) {
        return new LocalLexicalEmbeddingClient(
                properties.getCache().getSemantic().getEmbedding().getDimensions());
    }

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.embedding",
            name = "type",
            havingValue = "openai-compatible")
    EmbeddingClient openAiCompatibleEmbeddingClient(
            GatewayProperties properties,
            WebClient.Builder webClientBuilder,
            SemanticDependencyGuard guard,
            SemanticEmbeddingTelemetry telemetry,
            SemanticCacheConfigurationValidator validator) {
        return new OpenAiCompatibleEmbeddingClient(
                webClientBuilder,
                properties.getCache().getSemantic().getEmbedding(),
                guard,
                telemetry);
    }

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.vector-store",
            name = "type",
            havingValue = "in-memory",
            matchIfMissing = true)
    VectorStore inMemoryVectorStore(GatewayProperties properties, MeterRegistry registry) {
        return new InMemoryVectorStore(properties, registry);
    }
}
