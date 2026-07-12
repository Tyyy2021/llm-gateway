package com.llmgateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.semantic.redis.Float32VectorCodec;
import com.llmgateway.semantic.redis.LettuceRedisSearchConnection;
import com.llmgateway.semantic.redis.RedisIndexInfoParser;
import com.llmgateway.semantic.redis.RedisSearchReactiveCommands;
import com.llmgateway.semantic.redis.RedisSearchResponseParser;
import com.llmgateway.semantic.redis.RedisSemanticCacheKeyFactory;
import com.llmgateway.semantic.redis.RedisSemanticCacheWriter;
import com.llmgateway.semantic.redis.RedisVectorIndexManager;
import com.llmgateway.semantic.redis.RedisVectorSchema;
import com.llmgateway.semantic.redis.RedisVectorTelemetry;
import io.micrometer.core.instrument.MeterRegistry;
import io.lettuce.core.RedisURI;
import java.time.Duration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.util.StringUtils;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "gateway.cache.semantic.vector-store",
        name = "type",
        havingValue = "redis-stack")
public class RedisSearchClientConfiguration {

    @Bean
    RedisURI semanticRedisUri(RedisProperties properties) {
        return redisUri(properties);
    }

    @Bean
    LettuceRedisSearchConnection lettuceRedisSearchConnection(RedisURI semanticRedisUri) {
        return new LettuceRedisSearchConnection(semanticRedisUri);
    }

    @Bean
    RedisSearchReactiveCommands redisSearchReactiveCommands(
            LettuceRedisSearchConnection connection) {
        return new RedisSearchReactiveCommands(connection);
    }

    @Bean
    RedisVectorSchema redisVectorSchema(GatewayProperties properties) {
        return RedisVectorSchema.from(properties.getCache().getSemantic());
    }

    @Bean
    RedisSemanticCacheKeyFactory redisSemanticCacheKeyFactory(
            GatewayProperties properties) {
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        return new RedisSemanticCacheKeyFactory(
                semantic.getVectorStore().getKeyPrefix(),
                semantic.getEmbedding().getSpaceId());
    }

    @Bean
    Float32VectorCodec float32VectorCodec() {
        return new Float32VectorCodec();
    }

    @Bean
    RedisSearchResponseParser redisSearchResponseParser() {
        return new RedisSearchResponseParser();
    }

    @Bean
    RedisIndexInfoParser redisIndexInfoParser() {
        return new RedisIndexInfoParser();
    }

    @Bean
    RedisVectorTelemetry redisVectorTelemetry(MeterRegistry registry) {
        return new RedisVectorTelemetry(registry);
    }

    @Bean
    RedisVectorIndexManager redisVectorIndexManager(
            RedisVectorSchema schema,
            RedisSearchReactiveCommands commands,
            RedisIndexInfoParser infoParser,
            ReactiveStringRedisTemplate redisTemplate,
            MeterRegistry meterRegistry) {
        return new RedisVectorIndexManager(
                schema,
                commands,
                infoParser,
                redisTemplate,
                meterRegistry);
    }

    @Bean
    RedisSemanticCacheWriter redisSemanticCacheWriter(
            GatewayProperties properties,
            @Qualifier("semanticRawRedisTemplate")
            ReactiveRedisTemplate<byte[], byte[]> semanticRawRedisTemplate,
            ObjectMapper objectMapper,
            Float32VectorCodec vectorCodec,
            RedisSemanticCacheKeyFactory keys,
            RedisVectorSchema schema) {
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        return new RedisSemanticCacheWriter(
                semanticRawRedisTemplate,
                objectMapper,
                vectorCodec,
                keys,
                schema,
                semantic.getTtl(),
                semantic.getMaxEntriesPerNamespace());
    }

    @Bean
    ReactiveRedisTemplate<byte[], byte[]> semanticRawRedisTemplate(
            ReactiveRedisConnectionFactory connectionFactory) {
        return new ReactiveRedisTemplate<>(
                connectionFactory,
                RedisSerializationContext.byteArray());
    }

    static RedisURI redisUri(RedisProperties properties) {
        if (properties.getCluster() != null || properties.getSentinel() != null) {
            throw new IllegalStateException(
                    "Semantic Redis Search supports standalone topology only");
        }
        if (StringUtils.hasText(properties.getSsl().getBundle())) {
            throw new IllegalStateException(
                    "Semantic Redis Search does not support SSL bundles in S5");
        }

        Duration timeout = properties.getConnectTimeout() == null
                ? Duration.ofSeconds(2)
                : properties.getConnectTimeout();
        if (StringUtils.hasText(properties.getUrl())) {
            requireDatabaseZero(properties.getDatabase());
            RedisURI uri = RedisURI.create(properties.getUrl());
            if (StringUtils.hasText(uri.getSentinelMasterId())
                    || !uri.getSentinels().isEmpty()
                    || StringUtils.hasText(uri.getSocket())) {
                throw new IllegalStateException(
                        "Semantic Redis Search supports standalone topology only");
            }
            requireDatabaseZero(uri.getDatabase());
            uri.setTimeout(timeout);
            return uri;
        }

        requireDatabaseZero(properties.getDatabase());
        RedisURI.Builder builder = RedisURI.Builder
                .redis(properties.getHost(), properties.getPort())
                .withDatabase(properties.getDatabase())
                .withSsl(properties.getSsl().isEnabled())
                .withTimeout(timeout);
        if (StringUtils.hasText(properties.getUsername())) {
            if (!StringUtils.hasText(properties.getPassword())) {
                throw new IllegalStateException("Redis password is required with username");
            }
            builder.withAuthentication(properties.getUsername(), properties.getPassword());
        } else if (StringUtils.hasText(properties.getPassword())) {
            builder.withPassword(properties.getPassword().toCharArray());
        }
        if (StringUtils.hasText(properties.getClientName())) {
            builder.withClientName(properties.getClientName());
        }
        return builder.build();
    }

    private static void requireDatabaseZero(int database) {
        if (database != 0) {
            throw new IllegalStateException(
                    "Semantic Redis Search requires database 0");
        }
    }
}
