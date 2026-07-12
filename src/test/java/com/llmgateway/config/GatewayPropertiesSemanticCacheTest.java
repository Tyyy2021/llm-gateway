package com.llmgateway.config;

import java.time.Duration;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayPropertiesSemanticCacheTest {

    @Test
    void semanticCacheDefaultsAreConservative() {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();

        assertThat(semantic.isEnabled()).isFalse();
        assertThat(semantic.getTtl()).isEqualTo(Duration.ofMinutes(30));
        assertThat(semantic.getThreshold()).isEqualTo(0.95);
        assertThat(semantic.getTopK()).isEqualTo(3);
        assertThat(semantic.getMaxEntriesPerNamespace()).isEqualTo(10_000);
        assertThat(semantic.getNamespaceScope()).isEqualTo("tenant");
        assertThat(semantic.getOnlyWhenTemperatureBelow()).isEqualTo(0.3);
        assertThat(semantic.getOnlyWhenTopPBelow()).isEqualTo(0.3);
        assertThat(semantic.isAllowMissingTemperature()).isFalse();
        assertThat(semantic.getEmbedding().getType()).isEqualTo("local-lexical");
        assertThat(semantic.getEmbedding().getProvider()).isEqualTo("local-lexical");
        assertThat(semantic.getEmbedding().getModel()).isEqualTo("local-lexical-v1");
        assertThat(semantic.getEmbedding().getDimensions()).isEqualTo(256);
        assertThat(semantic.getEmbedding().getSpaceId()).isEqualTo("local-lexical-v1-256-v1");
        assertThat(semantic.getEmbedding().getTimeout()).isEqualTo(Duration.ofSeconds(1));
        assertThat(semantic.getEmbedding().getInputPer1k()).isNull();
        assertThat(semantic.getEmbedding().getCurrency()).isNull();
        assertThat(semantic.getResilience().getEmbedding().getMinimumNumberOfCalls()).isEqualTo(10);
        assertThat(semantic.getResilience().getEmbedding().getWaitDurationOpen())
                .isEqualTo(Duration.ofSeconds(30));
        GatewayProperties.SemanticVectorStore vectorStore = semantic.getVectorStore();
        assertThat(vectorStore.getType()).isEqualTo("in-memory");
        assertThat(vectorStore.getKeyPrefix()).isEqualTo("llmgw:semantic");
        assertThat(vectorStore.isInitializeSchema()).isTrue();
        assertThat(vectorStore.getTimeout()).isEqualTo(Duration.ofMillis(200));
    }
}
