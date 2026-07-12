package com.llmgateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.semantic.EmbeddingClient;
import com.llmgateway.semantic.InMemoryVectorStore;
import com.llmgateway.semantic.LocalLexicalEmbeddingClient;
import com.llmgateway.semantic.OpenAiCompatibleEmbeddingClient;
import com.llmgateway.semantic.SemanticDependencyGuard;
import com.llmgateway.semantic.SemanticEmbeddingTelemetry;
import com.llmgateway.semantic.VectorStore;
import com.llmgateway.semantic.redis.Float32VectorCodec;
import com.llmgateway.semantic.redis.RedisSearchReactiveCommands;
import com.llmgateway.semantic.redis.RedisSearchResponseParser;
import com.llmgateway.semantic.redis.RedisSemanticCacheWriter;
import com.llmgateway.semantic.redis.RedisStackVectorStore;
import com.llmgateway.semantic.redis.RedisVectorIndexManager;
import com.llmgateway.semantic.redis.RedisVectorSchema;
import com.llmgateway.semantic.redis.RedisVectorTelemetry;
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

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.vector-store",
            name = "type",
            havingValue = "redis-stack")
    VectorStore redisStackVectorStore(
            GatewayProperties properties,
            RedisVectorSchema schema,
            RedisVectorIndexManager indexManager,
            RedisSearchReactiveCommands commands,
            RedisSearchResponseParser searchParser,
            RedisSemanticCacheWriter writer,
            Float32VectorCodec vectorCodec,
            ObjectMapper objectMapper,
            SemanticDependencyGuard guard,
            RedisVectorTelemetry telemetry) {
        return new RedisStackVectorStore(
                schema,
                indexManager,
                commands,
                searchParser,
                writer,
                vectorCodec,
                objectMapper,
                guard,
                telemetry,
                properties.getCache().getSemantic().getVectorStore().getTimeout());
    }
}
