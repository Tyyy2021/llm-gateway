package com.llmgateway.config;

import java.time.Duration;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SemanticCacheConfigurationValidatorTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "relative/path",
            "ftp://embedding.example.com/v1",
            "https:///missing-host",
            "https://embedding.example.com/v1?region=test",
            "https://embedding.example.com/v1#fragment"
    })
    void openAiCompatibleEmbeddingRequiresAbsoluteHttpBaseUrl(String baseUrl) {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding().setBaseUrl(baseUrl);

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic embedding base-url must be an absolute HTTP(S) URI");
    }

    @Test
    void openAiCompatibleEmbeddingRequiresExplicitProvider() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding().setProvider("local-lexical");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties)
                .afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic embedding provider is required");
    }

    @Test
    void openAiCompatibleEmbeddingRequiresExplicitModel() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding().setModel("local-lexical-v1");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties)
                .afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic embedding model is required");
    }

    @Test
    void openAiCompatibleEmbeddingRequiresExplicitSpaceId() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding()
                .setSpaceId("local-lexical-v1-256-v1");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties)
                .afterPropertiesSet())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic embedding space-id is required");
    }

    @Test
    void enabledOpenAiEmbeddingRequiresApiKeyAndSpace() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding().setApiKey("");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic embedding api-key is required");
    }

    @Test
    void priceAndCurrencyMustBeConfiguredTogether() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding().setInputPer1k(0.0005);
        properties.getCache().getSemantic().getEmbedding().setCurrency(null);

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .hasMessage("Semantic embedding price and currency must be configured together");
    }

    @Test
    void currencyMustBeRecognizedByIso4217() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getEmbedding().setInputPer1k(0.0005);
        properties.getCache().getSemantic().getEmbedding().setCurrency("ZZZ");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic embedding currency must be an ISO 4217 code");
    }

    @Test
    void rejectsUnknownAdaptersAndInvalidBreakerValues() {
        GatewayProperties unknownAdapter = validProperties();
        unknownAdapter.getCache().getSemantic().getEmbedding().setType("mystery");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(unknownAdapter).validate())
                .hasMessage("Unsupported semantic embedding type: mystery");

        GatewayProperties invalidBreaker = validProperties();
        invalidBreaker.getCache().getSemantic().getResilience().getEmbedding()
                .setMinimumNumberOfCalls(21);

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(invalidBreaker).validate())
                .hasMessage("Semantic embedding circuit-breaker minimum calls must not exceed window size");
    }

    @Test
    void enabledRedisStackRequiresPositiveTimeoutAndPrefix() {
        GatewayProperties properties = validRedisProperties();
        properties.getCache().getSemantic().getVectorStore().setKeyPrefix(" ");

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic Redis key-prefix is required");
    }

    @ParameterizedTest
    @MethodSource("invalidMillisecondDurations")
    void semanticTtlMustBeAtLeastOneMillisecond(Duration ttl) {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().setTtl(ttl);

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic TTL must be at least 1ms");
    }

    private static Stream<Duration> invalidMillisecondDurations() {
        return Stream.of(
                (Duration) null,
                Duration.ZERO,
                Duration.ofSeconds(-1),
                Duration.ofNanos(999_999),
                Duration.ofSeconds(Long.MAX_VALUE));
    }

    @Test
    void redisTimeoutMustBeAtLeastOneMillisecond() {
        GatewayProperties properties = validRedisProperties();
        properties.getCache().getSemantic().getVectorStore()
                .setTimeout(Duration.ofNanos(999_999));

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Semantic Redis timeout must be at least 1ms");
    }

    @Test
    void circuitBreakerOpenWaitMustBeAtLeastOneMillisecond() {
        GatewayProperties properties = validProperties();
        properties.getCache().getSemantic().getResilience().getEmbedding()
                .setWaitDurationOpen(Duration.ofNanos(999_999));

        assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Semantic embedding circuit-breaker open wait must be at least 1ms");
    }

    @Test
    void oneMillisecondDurationBoundariesAreAccepted() {
        GatewayProperties properties = validRedisProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.setTtl(Duration.ofMillis(1));
        semantic.getVectorStore().setTimeout(Duration.ofMillis(1));
        semantic.getResilience().getEmbedding().setWaitDurationOpen(Duration.ofMillis(1));
        semantic.getResilience().getVectorStore().setWaitDurationOpen(Duration.ofMillis(1));

        assertThatCode(() -> new SemanticCacheConfigurationValidator(properties).validate())
                .doesNotThrowAnyException();
    }

    private GatewayProperties validProperties() {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.setEnabled(true);
        GatewayProperties.SemanticEmbedding embedding = semantic.getEmbedding();
        embedding.setType("openai-compatible");
        embedding.setProvider("bailian");
        embedding.setBaseUrl("https://dashscope.aliyuncs.com/compatible-mode/v1");
        embedding.setApiKey("test-key");
        embedding.setModel("text-embedding-v4");
        embedding.setDimensions(1024);
        embedding.setSpaceId("qwen-text-embedding-v4-1024-v1");
        return properties;
    }

    private GatewayProperties validRedisProperties() {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.setEnabled(true);
        semantic.getVectorStore().setType("redis-stack");
        semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
        semantic.getVectorStore().setTimeout(Duration.ofMillis(200));
        return properties;
    }
}
