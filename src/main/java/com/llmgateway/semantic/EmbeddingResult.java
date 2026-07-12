package com.llmgateway.semantic;

import java.util.Objects;

public record EmbeddingResult(
        float[] vector,
        String provider,
        String model,
        int dimensions,
        Long promptTokens) {

    public EmbeddingResult {
        Objects.requireNonNull(vector, "vector");
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(model, "model");
        if (dimensions <= 0 || vector.length != dimensions) {
            throw new IllegalArgumentException("Embedding dimensions do not match vector length");
        }
        vector = vector.clone();
    }

    @Override
    public float[] vector() {
        return vector.clone();
    }
}
