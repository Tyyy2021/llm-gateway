package com.llmgateway.semantic;

import java.util.Objects;

public record SemanticCacheProbe(
        RenderedPrompt renderedPrompt,
        String namespace,
        String namespaceHash,
        String embeddingSpace,
        EmbeddingResult embedding) {

    public SemanticCacheProbe {
        Objects.requireNonNull(renderedPrompt, "renderedPrompt");
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(embedding, "embedding");
    }

    public boolean matches(
            String expectedNamespace,
            String expectedNamespaceHash,
            String expectedRendererVersion,
            String expectedSpace) {
        return namespace.equals(expectedNamespace)
                && namespaceHash.equals(expectedNamespaceHash)
                && renderedPrompt.version().equals(expectedRendererVersion)
                && embeddingSpace.equals(expectedSpace);
    }
}
