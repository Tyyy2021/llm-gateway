package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import com.llmgateway.semantic.SemanticDependency;
import com.llmgateway.semantic.SemanticDependencyGuard;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.Exceptions;

@Component
@ConditionalOnProperty(
        prefix = "gateway.cache.semantic.vector-store",
        name = "type",
        havingValue = "redis-stack")
public final class RedisVectorIndexInitializer implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(
            RedisVectorIndexInitializer.class);

    private final RedisVectorIndexLifecycle lifecycle;
    private final SemanticDependencyGuard guard;
    private final boolean enabled;
    private final Duration timeout;

    public RedisVectorIndexInitializer(
            RedisVectorIndexLifecycle lifecycle,
            SemanticDependencyGuard guard,
            GatewayProperties properties) {
        this.lifecycle = lifecycle;
        this.guard = guard;
        this.enabled = properties.getCache().getSemantic().isEnabled();
        this.timeout = properties.getCache().getSemantic().getVectorStore().getTimeout();
    }

    @Override
    public void run(ApplicationArguments arguments) {
        if (!enabled) {
            return;
        }
        try {
            guard.execute(
                            SemanticDependency.VECTOR_STORE,
                            timeout,
                            lifecycle::ensureReady)
                    .block(timeout.plusSeconds(1));
        } catch (RuntimeException error) {
            Throwable unwrapped = Exceptions.unwrap(error);
            if (unwrapped instanceof RedisSchemaMismatchException mismatch) {
                throw mismatch;
            }
            log.warn("semantic_index_initialization dependency=vector_store outcome=unavailable");
        }
    }
}
