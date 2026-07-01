package com.llmgateway.provider;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface LlmProvider {

    String type();

    Mono<Object> chat(ChatRequest request, GatewayProperties.Provider provider);

    Flux<ServerSentEvent<String>> chatStream(ChatRequest request, GatewayProperties.Provider provider);
}
