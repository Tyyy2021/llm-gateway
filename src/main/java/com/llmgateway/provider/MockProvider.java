package com.llmgateway.provider;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class MockProvider implements LlmProvider {

    private static final String TYPE = "mock";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public Mono<Object> chat(ChatRequest request, GatewayProperties.Provider provider) {
        Mono<Object> response = switch (provider.getMockBehavior()) {
            case "fail-400" -> Mono.error(new ProviderException(400, "Mock provider returned HTTP 400"));
            case "fail-429" -> Mono.error(new ProviderException(429, "Mock provider returned HTTP 429"));
            case "fail-500" -> Mono.error(new ProviderException(500, "Mock provider returned HTTP 500"));
            case "timeout" -> Mono.delay(effectiveDelay(provider.getMockDelay(), Duration.ofSeconds(60)))
                    .then(Mono.just(successResponse(request, provider)));
            default -> Mono.just(successResponse(request, provider));
        };

        if (!"timeout".equals(provider.getMockBehavior()) && !provider.getMockDelay().isZero()) {
            return Mono.delay(provider.getMockDelay()).then(response);
        }
        return response;
    }

    @Override
    public Flux<ServerSentEvent<String>> chatStream(ChatRequest request, GatewayProperties.Provider provider) {
        return switch (provider.getMockBehavior()) {
            case "fail-400" -> Flux.error(new ProviderException(400, "Mock provider returned HTTP 400"));
            case "fail-429" -> Flux.error(new ProviderException(429, "Mock provider returned HTTP 429"));
            case "fail-500" -> Flux.error(new ProviderException(500, "Mock provider returned HTTP 500"));
            case "timeout" -> Flux.interval(effectiveDelay(provider.getMockDelay(), Duration.ofSeconds(60)))
                    .take(1)
                    .map(ignored -> dataEvent(chunk(request, provider, provider.getMockResponse())))
                    .concatWithValues(doneEvent());
            case "stream-fail-after-first" -> Flux.just(dataEvent(chunk(request, provider, "first-chunk")))
                    .concatWith(Flux.error(new ProviderException(500, "Mock stream failed after first chunk")));
            default -> Flux.just(
                    dataEvent(chunk(request, provider, provider.getMockResponse())),
                    doneEvent());
        };
    }

    private Duration effectiveDelay(Duration configuredDelay, Duration fallbackDelay) {
        if (configuredDelay == null || configuredDelay.isZero() || configuredDelay.isNegative()) {
            return fallbackDelay;
        }
        return configuredDelay;
    }

    private Object successResponse(ChatRequest request, GatewayProperties.Provider provider) {
        return Map.of(
                "id", "mock-" + provider.getName(),
                "object", "chat.completion",
                "created", System.currentTimeMillis() / 1000,
                "model", request.getModel(),
                "choices", List.of(Map.of(
                        "index", 0,
                        "message", Map.of(
                                "role", "assistant",
                                "content", provider.getMockResponse()),
                        "finish_reason", "stop")),
                "usage", Map.of(
                        "prompt_tokens", 1,
                        "completion_tokens", 1,
                        "total_tokens", 2));
    }

    private String chunk(ChatRequest request, GatewayProperties.Provider provider, String content) {
        return """
                {"id":"mock-%s","object":"chat.completion.chunk","model":"%s","choices":[{"index":0,"delta":{"role":"assistant","content":"%s"},"finish_reason":null}]}"""
                .formatted(provider.getName(), request.getModel(), content);
    }

    private ServerSentEvent<String> dataEvent(String data) {
        return ServerSentEvent.builder(data).build();
    }

    private ServerSentEvent<String> doneEvent() {
        return ServerSentEvent.builder("[DONE]").build();
    }
}
