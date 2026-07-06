package com.llmgateway.semantic;

public record ScoredSemanticCacheEntry(SemanticCacheEntry entry, float similarity) {
}
