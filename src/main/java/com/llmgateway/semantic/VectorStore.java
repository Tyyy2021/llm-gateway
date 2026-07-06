package com.llmgateway.semantic;

import java.util.List;
import reactor.core.publisher.Mono;

public interface VectorStore {

    Mono<List<ScoredSemanticCacheEntry>> search(String namespace, float[] vector, int topK);

    Mono<Void> upsert(SemanticCacheEntry entry);
}
