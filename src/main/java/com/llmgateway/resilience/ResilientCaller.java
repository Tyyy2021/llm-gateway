package com.llmgateway.resilience;

import com.llmgateway.pipeline.GatewayContext;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface ResilientCaller {

    Mono<Object> call(GatewayContext context);

    Flux<ServerSentEvent<String>> callStream(GatewayContext context);
}
