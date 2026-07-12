package com.llmgateway.semantic;

public enum SemanticDependency {
    EMBEDDING("embedding"),
    VECTOR_STORE("vector_store");

    private final String metricTag;

    SemanticDependency(String metricTag) {
        this.metricTag = metricTag;
    }

    public String metricTag() {
        return metricTag;
    }
}
