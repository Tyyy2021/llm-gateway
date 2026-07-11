package com.llmgateway.semantic;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EmbeddingResultTest {

    @Test
    void protectsVectorFromCallerMutation() {
        float[] source = {0.1f, 0.2f};
        EmbeddingResult result = new EmbeddingResult(source, "local", "local-v1", 2, null);

        source[0] = 9.0f;
        float[] returned = result.vector();
        returned[1] = 8.0f;

        assertThat(result.vector()).containsExactly(0.1f, 0.2f);
    }

    @Test
    void rejectsDimensionMismatch() {
        assertThatThrownBy(() -> new EmbeddingResult(
                new float[]{1.0f}, "local", "local-v1", 2, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dimensions");
    }
}
