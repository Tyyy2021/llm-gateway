package com.llmgateway.config;

import java.net.URI;
import java.time.Duration;
import java.util.Currency;
import java.util.Set;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
public class SemanticCacheConfigurationValidator implements InitializingBean {
    private final GatewayProperties properties;

    public SemanticCacheConfigurationValidator(GatewayProperties properties) {
        this.properties = properties;
    }

    @Override
    public void afterPropertiesSet() {
        validate();
    }

    void validate() {
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        require(semantic.getThreshold() >= 0 && semantic.getThreshold() <= 1,
                "Semantic threshold must be between 0 and 1");
        require(semantic.getTopK() > 0, "Semantic top-k must be positive");
        require(semantic.getMaxEntriesPerNamespace() > 0,
                "Semantic max-entries-per-namespace must be positive");
        requireAtLeastOneMillisecond(
                semantic.getTtl(),
                "Semantic TTL must be at least 1ms");

        GatewayProperties.SemanticEmbedding embedding = semantic.getEmbedding();
        require(StringUtils.hasText(embedding.getType()), "Semantic embedding type is required");
        require(Set.of("local-lexical", "openai-compatible").contains(embedding.getType()),
                "Unsupported semantic embedding type: " + embedding.getType());
        require(StringUtils.hasText(embedding.getModel()), "Semantic embedding model is required");
        require(StringUtils.hasText(embedding.getSpaceId()), "Semantic embedding space-id is required");
        require(embedding.getDimensions() > 0, "Semantic embedding dimensions must be positive");
        require(embedding.getTimeout() != null && !embedding.getTimeout().isNegative()
                        && !embedding.getTimeout().isZero(),
                "Semantic embedding timeout must be positive");

        if ("openai-compatible".equals(embedding.getType())) {
            require(StringUtils.hasText(embedding.getBaseUrl()),
                    "Semantic embedding base-url is required");
            require(isAbsoluteHttpUri(embedding.getBaseUrl()),
                    "Semantic embedding base-url must be an absolute HTTP(S) URI");
            require(StringUtils.hasText(embedding.getProvider())
                            && !"local-lexical".equals(embedding.getProvider()),
                    "Semantic embedding provider is required");
            require(!"local-lexical-v1".equals(embedding.getModel()),
                    "Semantic embedding model is required");
            require(!"local-lexical-v1-256-v1".equals(embedding.getSpaceId()),
                    "Semantic embedding space-id is required");
            if (semantic.isEnabled()) {
                require(StringUtils.hasText(embedding.getApiKey()),
                        "Semantic embedding api-key is required");
            }
        }

        boolean hasPrice = embedding.getInputPer1k() != null;
        boolean hasCurrency = StringUtils.hasText(embedding.getCurrency());
        require(hasPrice == hasCurrency,
                "Semantic embedding price and currency must be configured together");
        if (hasPrice) {
            require(Double.isFinite(embedding.getInputPer1k())
                            && embedding.getInputPer1k() >= 0,
                    "Semantic embedding input-per-1k must be finite and non-negative");
            require(isIso4217Currency(embedding.getCurrency()),
                    "Semantic embedding currency must be an ISO 4217 code");
        }

        GatewayProperties.SemanticVectorStore vectorStore = semantic.getVectorStore();
        require(StringUtils.hasText(vectorStore.getType()),
                "Semantic vector-store type is required");
        require(Set.of("in-memory", "redis-stack").contains(vectorStore.getType()),
                "Unsupported semantic vector-store type: " + vectorStore.getType());
        if ("redis-stack".equals(vectorStore.getType())) {
            require(StringUtils.hasText(vectorStore.getKeyPrefix()),
                    "Semantic Redis key-prefix is required");
            requireAtLeastOneMillisecond(
                    vectorStore.getTimeout(),
                    "Semantic Redis timeout must be at least 1ms");
        }
        validateCircuitBreaker("embedding", semantic.getResilience().getEmbedding());
        validateCircuitBreaker("vector-store", semantic.getResilience().getVectorStore());
    }

    private void validateCircuitBreaker(
            String name,
            GatewayProperties.SemanticCircuitBreaker circuitBreaker) {
        require(circuitBreaker.getFailureRateThreshold() > 0
                        && circuitBreaker.getFailureRateThreshold() <= 100,
                "Semantic " + name + " circuit-breaker failure rate must be in (0, 100]");
        require(circuitBreaker.getSlidingWindowSize() > 0,
                "Semantic " + name + " circuit-breaker window size must be positive");
        require(circuitBreaker.getMinimumNumberOfCalls() > 0,
                "Semantic " + name + " circuit-breaker minimum calls must be positive");
        require(circuitBreaker.getMinimumNumberOfCalls()
                        <= circuitBreaker.getSlidingWindowSize(),
                "Semantic " + name
                        + " circuit-breaker minimum calls must not exceed window size");
        requireAtLeastOneMillisecond(
                circuitBreaker.getWaitDurationOpen(),
                "Semantic " + name + " circuit-breaker open wait must be at least 1ms");
        require(circuitBreaker.getPermittedCallsHalfOpen() > 0,
                "Semantic " + name + " circuit-breaker half-open calls must be positive");
    }

    private void requireAtLeastOneMillisecond(Duration value, String message) {
        try {
            require(value != null && value.toMillis() >= 1, message);
        } catch (ArithmeticException error) {
            throw new IllegalStateException(message, error);
        }
    }

    private boolean isAbsoluteHttpUri(String value) {
        try {
            URI uri = URI.create(value);
            return uri.isAbsolute()
                    && ("http".equalsIgnoreCase(uri.getScheme())
                            || "https".equalsIgnoreCase(uri.getScheme()))
                    && StringUtils.hasText(uri.getHost())
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null;
        } catch (IllegalArgumentException error) {
            return false;
        }
    }

    private boolean isIso4217Currency(String value) {
        try {
            Currency.getInstance(value);
            return true;
        } catch (IllegalArgumentException error) {
            return false;
        }
    }

    private void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
