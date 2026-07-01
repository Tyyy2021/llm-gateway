package com.llmgateway.stream;

import org.springframework.http.HttpHeaders;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;

public record StreamGatewayResponse(HttpHeaders headers, Flux<ServerSentEvent<String>> body) {
}
