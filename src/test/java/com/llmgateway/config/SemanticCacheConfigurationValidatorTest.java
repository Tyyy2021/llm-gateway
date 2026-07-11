package com.llmgateway.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SemanticCacheConfigurationValidatorTest {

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
}
