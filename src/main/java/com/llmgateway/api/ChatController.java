package com.llmgateway.api;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayPipeline;
import com.llmgateway.stream.StreamGatewayPipeline;
import jakarta.validation.Valid;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/v1")
public class ChatController {

    private final GatewayPipeline pipeline;
    private final StreamGatewayPipeline streamPipeline;

    public ChatController(GatewayPipeline pipeline, StreamGatewayPipeline streamPipeline) {
        this.pipeline = pipeline;
        this.streamPipeline = streamPipeline;
    }

    @PostMapping("/chat/completions")
    public Mono<ResponseEntity<?>> chatCompletions(
            @RequestHeader HttpHeaders headers,
            @Valid @RequestBody ChatRequest request) {
        if (request.isStream()) {
            return streamPipeline.handle(GatewayContext.create(request, headers))
                    .map(response -> ResponseEntity.ok()
                            .contentType(MediaType.TEXT_EVENT_STREAM)
                            .headers(response.headers())
                            .body(response.body()));
        }

        return pipeline.handle(GatewayContext.create(request, headers))
                .map(response -> ResponseEntity.status(response.status())
                        .headers(response.headers())
                        .body(response.body()));
    }

    @GetMapping("/models")
    public Mono<ResponseEntity<Object>> models() {
        return pipeline.models()
                .map(ResponseEntity::ok);
    }
}
