package com.llmgateway.semantic;

import reactor.core.publisher.Mono;

public interface EmbeddingClient {

    Mono<EmbeddingResult> embed(String model, String input);
}
