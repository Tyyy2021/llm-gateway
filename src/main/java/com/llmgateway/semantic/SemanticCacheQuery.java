package com.llmgateway.semantic;

import java.util.Objects;

public record SemanticCacheQuery(
        String namespace,
        String namespaceHash,
        String rendererVersion,
        String embeddingSpace,
        float[] vector,
        int topK) {

    public SemanticCacheQuery {
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(rendererVersion, "rendererVersion");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(vector, "vector");
        if (topK <= 0) {
            throw new IllegalArgumentException("topK must be positive");
        }
        vector = vector.clone();
    }

    float cosineSimilarity(SemanticCacheEntry entry) {
        return entry.cosineSimilarity(vector);
    }

    @Override
    public float[] vector() {
        return vector.clone();
    }
}
