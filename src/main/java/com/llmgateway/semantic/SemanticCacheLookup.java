package com.llmgateway.semantic;

public record SemanticCacheLookup(boolean hit, Object cached, Float similarity) {

    public static SemanticCacheLookup miss() {
        return new SemanticCacheLookup(false, null, null);
    }

    public static SemanticCacheLookup hit(Object cached, float similarity) {
        return new SemanticCacheLookup(true, cached, similarity);
    }
}
