package com.llmgateway.semantic;

public record ScoredSemanticCacheEntry(
        SemanticCacheCandidate entry,
        float similarity) {
}
