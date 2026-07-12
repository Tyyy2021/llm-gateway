package com.llmgateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.semantic.InMemoryVectorStore;
import com.llmgateway.semantic.SemanticDependencyGuard;
import com.llmgateway.semantic.SemanticEmbeddingTelemetry;
import com.llmgateway.semantic.VectorStore;
import com.llmgateway.semantic.redis.LettuceRedisSearchConnection;
import com.llmgateway.semantic.redis.RedisStackVectorStore;
import com.llmgateway.semantic.redis.RedisVectorIndexInitializer;
import com.llmgateway.semantic.redis.RedisVectorIndexLifecycle;
import com.llmgateway.semantic.redis.RedisVectorIndexManager;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticRedisAdapterConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(
                    TestDependencies.class,
                    RedisSearchClientConfiguration.class,
                    SemanticAdapterConfiguration.class,
                    RedisVectorIndexInitializer.class)
            .withPropertyValues(
                    "gateway.providers[0].name=test-provider",
                    "gateway.providers[0].base-url=http://localhost:9999");

    @Test
    void defaultsToInMemoryWithoutCreatingRedisSearchInfrastructure() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(VectorStore.class);
            assertThat(context.getBean(VectorStore.class))
                    .isInstanceOf(InMemoryVectorStore.class);
            assertThat(context).doesNotHaveBean(RedisStackVectorStore.class);
            assertThat(context).doesNotHaveBean(LettuceRedisSearchConnection.class);
            assertThat(context).doesNotHaveBean("semanticRawRedisTemplate");
        });
    }

    @Test
    void selectsRedisStackWithoutCreatingInMemoryStore() {
        contextRunner
                .withPropertyValues(
                        "gateway.cache.semantic.vector-store.type=redis-stack",
                        "gateway.cache.semantic.vector-store.key-prefix=llmgw:semantic",
                        "gateway.cache.semantic.embedding.dimensions=4",
                        "gateway.cache.semantic.embedding.space-id=test-space-v1",
                        "spring.data.redis.host=127.0.0.1",
                        "spring.data.redis.port=6379")
                .run(context -> {
                    assertThat(context).hasSingleBean(VectorStore.class);
                    assertThat(context.getBean(VectorStore.class))
                            .isInstanceOf(RedisStackVectorStore.class);
                    assertThat(context).doesNotHaveBean(InMemoryVectorStore.class);
                    assertThat(context).hasSingleBean(LettuceRedisSearchConnection.class);
                    assertThat(context).hasBean("semanticRawRedisTemplate");
                    assertThat(context).hasSingleBean(RedisVectorIndexLifecycle.class);
                    assertThat(context).hasSingleBean(RedisVectorIndexManager.class);
                    assertThat(context.getBean(RedisVectorIndexLifecycle.class))
                            .isSameAs(context.getBean(RedisVectorIndexManager.class));
                    assertThat(context).hasSingleBean(RedisVectorIndexInitializer.class);
                });
    }

    @Test
    void disabledRedisStackInitializerSkipsLifecycleInSpringContext() {
        AtomicInteger calls = new AtomicInteger();
        new ApplicationContextRunner()
                .withUserConfiguration(
                        InitializerTestDependencies.class,
                        RedisVectorIndexInitializer.class)
                .withBean(
                        RedisVectorIndexLifecycle.class,
                        () -> () -> {
                            calls.incrementAndGet();
                            return Mono.empty();
                        })
                .withPropertyValues(
                        "gateway.providers[0].name=test-provider",
                        "gateway.providers[0].base-url=http://localhost:9999",
                        "gateway.cache.semantic.enabled=false",
                        "gateway.cache.semantic.vector-store.type=redis-stack")
                .run(context -> {
                    assertThat(context).hasSingleBean(RedisVectorIndexLifecycle.class);
                    assertThat(context).hasSingleBean(RedisVectorIndexInitializer.class);

                    context.getBean(RedisVectorIndexInitializer.class).run(null);

                    assertThat(calls).hasValue(0);
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({GatewayProperties.class, RedisProperties.class})
    static class TestDependencies {
        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }

        @Bean
        WebClient.Builder webClientBuilder() {
            return WebClient.builder();
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        SemanticCacheConfigurationValidator semanticCacheConfigurationValidator(
                GatewayProperties properties) {
            return new SemanticCacheConfigurationValidator(properties);
        }

        @Bean
        LettuceConnectionFactory reactiveRedisConnectionFactory() {
            return new LettuceConnectionFactory("127.0.0.1", 6379);
        }

        @Bean
        ReactiveStringRedisTemplate reactiveStringRedisTemplate(
                ReactiveRedisConnectionFactory connectionFactory) {
            return new ReactiveStringRedisTemplate(connectionFactory);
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
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(GatewayProperties.class)
    static class InitializerTestDependencies {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        SemanticCacheConfigurationValidator semanticCacheConfigurationValidator(
                GatewayProperties properties) {
            return new SemanticCacheConfigurationValidator(properties);
        }

        @Bean
        SemanticDependencyGuard semanticDependencyGuard(
                GatewayProperties properties,
                MeterRegistry meterRegistry,
                SemanticCacheConfigurationValidator validator) {
            return new SemanticDependencyGuard(properties, meterRegistry, validator);
        }
    }
}
