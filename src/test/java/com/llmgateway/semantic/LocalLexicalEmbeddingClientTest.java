package com.llmgateway.semantic;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LocalLexicalEmbeddingClientTest {

    private final LocalLexicalEmbeddingClient client = new LocalLexicalEmbeddingClient();

    @Test
    void returnsDeterministicNormalizedVectors() {
        float[] first = client.embed("local-lexical-v1", "cache cache gateway").block();
        float[] second = client.embed("local-lexical-v1", "cache cache gateway").block();

        assertThat(first).containsExactly(second);
        assertThat(norm(first)).isBetween(0.999f, 1.001f);
    }

    @Test
    void similarTextsScoreHigherThanUnrelatedTexts() {
        float[] base = client.embed("local-lexical-v1", "gateway exact cache saves cost").block();
        float[] similar = client.embed("local-lexical-v1", "gateway semantic cache saves cost").block();
        float[] unrelated = client.embed("local-lexical-v1", "weather forecast tomorrow rain").block();

        assertThat(LocalLexicalEmbeddingClient.cosine(base, similar))
                .isGreaterThan(LocalLexicalEmbeddingClient.cosine(base, unrelated));
    }

    @Test
    void blankInputReturnsZeroVector() {
        float[] vector = client.embed("local-lexical-v1", "   ").block();

        assertThat(vector).hasSize(LocalLexicalEmbeddingClient.DEFAULT_DIMENSIONS);
        assertThat(norm(vector)).isEqualTo(0.0f);
    }

    private float norm(float[] vector) {
        double sum = 0;
        for (float value : vector) {
            sum += value * value;
        }
        return (float) Math.sqrt(sum);
    }
}
