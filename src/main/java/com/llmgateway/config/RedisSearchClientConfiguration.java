package com.llmgateway.config;

import com.llmgateway.semantic.redis.LettuceRedisSearchConnection;
import com.llmgateway.semantic.redis.RedisSearchReactiveCommands;
import io.lettuce.core.RedisURI;
import java.time.Duration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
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
            RedisURI uri = RedisURI.create(properties.getUrl());
            if (StringUtils.hasText(uri.getSentinelMasterId())
                    || !uri.getSentinels().isEmpty()
                    || StringUtils.hasText(uri.getSocket())) {
                throw new IllegalStateException(
                        "Semantic Redis Search supports standalone topology only");
            }
            uri.setTimeout(timeout);
            return uri;
        }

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
}
