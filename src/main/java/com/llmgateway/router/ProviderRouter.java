package com.llmgateway.router;

import com.llmgateway.api.dto.ChatRequest;
import reactor.core.publisher.Mono;

public interface ProviderRouter {

    Mono<RoutingDecision> route(ChatRequest request);
}
