package com.llmgateway.semantic;

import reactor.core.publisher.Mono;

public interface EmbeddingClient {

    Mono<float[]> embed(String model, String input);
}
