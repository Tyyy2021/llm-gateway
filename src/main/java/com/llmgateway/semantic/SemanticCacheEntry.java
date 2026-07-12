package com.llmgateway.semantic;

import java.time.Instant;
import java.util.Objects;

public record SemanticCacheEntry(
        String id,
        String namespace,
        String namespaceHash,
        String promptHash,
        String rendererVersion,
        String embeddingSpace,
        float[] embedding,
        Object responseBody,
        Instant createdAt,
        Instant expiresAt) {

    public SemanticCacheEntry {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(promptHash, "promptHash");
        Objects.requireNonNull(rendererVersion, "rendererVersion");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(embedding, "embedding");
        Objects.requireNonNull(responseBody, "responseBody");
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(expiresAt, "expiresAt");
        embedding = embedding.clone();
    }

    float cosineSimilarity(float[] queryVector) {
        return LocalLexicalEmbeddingClient.cosine(queryVector, embedding);
    }

    @Override
    public float[] embedding() {
        return embedding.clone();
    }
}
