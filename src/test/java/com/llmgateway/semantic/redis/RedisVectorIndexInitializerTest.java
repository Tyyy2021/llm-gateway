package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import com.llmgateway.config.SemanticCacheConfigurationValidator;
import com.llmgateway.semantic.SemanticDependencyGuard;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisVectorIndexInitializerTest {

    @Test
    void disabledSemanticCacheSkipsIndexInitialization() {
        GatewayProperties properties = properties(false);
        AtomicInteger calls = new AtomicInteger();
        RedisVectorIndexInitializer initializer = new RedisVectorIndexInitializer(
                () -> {
                    calls.incrementAndGet();
                    return Mono.error(new RedisSchemaMismatchException("mismatch"));
                },
                guard(properties),
                properties);

        initializer.run(null);

        assertThat(calls).hasValue(0);
    }

    @Test
    void enabledSemanticCacheStillPropagatesSchemaMismatch() {
        GatewayProperties properties = properties(true);
        AtomicInteger calls = new AtomicInteger();
        RedisVectorIndexInitializer initializer = new RedisVectorIndexInitializer(
                () -> {
                    calls.incrementAndGet();
                    return Mono.error(new RedisSchemaMismatchException("mismatch"));
                },
                guard(properties),
                properties);

        assertThatThrownBy(() -> initializer.run(null))
                .isInstanceOf(RedisSchemaMismatchException.class)
                .hasMessage("mismatch");
        assertThat(calls).hasValue(1);
    }

    private GatewayProperties properties(boolean enabled) {
        GatewayProperties properties = new GatewayProperties();
        properties.getCache().getSemantic().setEnabled(enabled);
        return properties;
    }

    private SemanticDependencyGuard guard(GatewayProperties properties) {
        return new SemanticDependencyGuard(
                properties,
                new SimpleMeterRegistry(),
                new SemanticCacheConfigurationValidator(properties));
    }
}
