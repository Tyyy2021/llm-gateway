package com.llmgateway.semantic;

import java.time.Instant;
import java.util.Objects;

public record SemanticCacheCandidate(
        String id,
        String namespace,
        String namespaceHash,
        String promptHash,
        String rendererVersion,
        String embeddingSpace,
        Object responseBody,
        Instant createdAt) {

    public SemanticCacheCandidate {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(promptHash, "promptHash");
        Objects.requireNonNull(rendererVersion, "rendererVersion");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(responseBody, "responseBody");
        Objects.requireNonNull(createdAt, "createdAt");
    }
}
