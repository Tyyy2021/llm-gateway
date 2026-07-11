package com.llmgateway.semantic;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class LocalLexicalEmbeddingClientTest {

    private final LocalLexicalEmbeddingClient client = new LocalLexicalEmbeddingClient();

    @Test
    void returnsEmbeddingResultMetadata() {
        StepVerifier.create(client.embed("local-lexical-v1", "semantic cache"))
                .assertNext(result -> {
                    assertThat(result.provider()).isEqualTo("local-lexical");
                    assertThat(result.model()).isEqualTo("local-lexical-v1");
                    assertThat(result.dimensions()).isEqualTo(256);
                    assertThat(result.promptTokens()).isNull();
                    assertThat(result.vector()).hasSize(256);
                })
                .verifyComplete();
    }

    @Test
    void similarTextsScoreHigherThanUnrelatedTexts() {
        float[] base = client.embed("local-lexical-v1", "gateway exact cache saves cost").block().vector();
        float[] similar = client.embed("local-lexical-v1", "gateway semantic cache saves cost").block().vector();
        float[] unrelated = client.embed("local-lexical-v1", "weather forecast tomorrow rain").block().vector();

        assertThat(LocalLexicalEmbeddingClient.cosine(base, similar))
                .isGreaterThan(LocalLexicalEmbeddingClient.cosine(base, unrelated));
    }

    @Test
    void blankInputReturnsZeroVector() {
        float[] vector = client.embed("local-lexical-v1", "   ").block().vector();

        assertThat(vector).hasSize(LocalLexicalEmbeddingClient.DEFAULT_DIMENSIONS);
        assertThat(norm(vector)).isEqualTo(0.0f);
    }

    @Test
    void cosinePreservesTinyFiniteValues() {
        float[] vector = {1.0e-30f, -1.0e-30f};

        assertThat(LocalLexicalEmbeddingClient.cosine(vector, vector)).isEqualTo(1.0f);
    }

    private float norm(float[] vector) {
        double sum = 0;
        for (float value : vector) {
            sum += (double) value * value;
        }
        return (float) Math.sqrt(sum);
    }
}
