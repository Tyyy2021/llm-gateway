package com.llmgateway.semantic;

import java.time.Instant;

public record SemanticCacheEntry(
        String id,
        String namespace,
        String tenant,
        String model,
        String promptHash,
        String rendererVersion,
        String embeddingModel,
        float[] embedding,
        Object responseBody,
        Instant createdAt,
        Instant expiresAt) {
}
