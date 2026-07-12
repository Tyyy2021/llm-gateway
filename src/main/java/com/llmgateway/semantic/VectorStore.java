package com.llmgateway.semantic;

import java.util.List;
import reactor.core.publisher.Mono;

public interface VectorStore {

    Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query);

    Mono<Void> upsert(SemanticCacheEntry entry);
}
