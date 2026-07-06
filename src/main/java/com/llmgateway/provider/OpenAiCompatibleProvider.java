package com.llmgateway.provider;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.util.StringUtils;
import org.springframework.stereotype.Component;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class OpenAiCompatibleProvider implements LlmProvider {

    private static final String TYPE = "openai-compatible";
    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE_TYPE =
            new ParameterizedTypeReference<>() {
            };

    private final WebClient.Builder webClientBuilder;
    private final ConcurrentMap<String, WebClient> webClients = new ConcurrentHashMap<>();

    public OpenAiCompatibleProvider(WebClient.Builder webClientBuilder) {
        this.webClientBuilder = webClientBuilder;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public Mono<Object> chat(ChatRequest request, GatewayProperties.Provider provider) {
        return Mono.defer(() -> webClient(provider).post()
                .uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .retrieve()
                .onStatus(HttpStatusCode::isError, response -> response.bodyToMono(String.class)
                        .defaultIfEmpty("")
                        .flatMap(body -> Mono.error(new ProviderException(
                                response.statusCode().value(),
                                "Provider %s returned HTTP %d: %s".formatted(
                                        provider.getName(), response.statusCode().value(), body)))))
                .bodyToMono(Object.class));
    }

    @Override
    public Flux<ServerSentEvent<String>> chatStream(ChatRequest request, GatewayProperties.Provider provider) {
        return Flux.defer(() -> webClient(provider).post()
                .uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request)
                .retrieve()
                .onStatus(HttpStatusCode::isError, response -> response.bodyToMono(String.class)
                        .defaultIfEmpty("")
                        .flatMap(body -> Mono.error(new ProviderException(
                                response.statusCode().value(),
                                "Provider %s returned HTTP %d: %s".formatted(
                                        provider.getName(), response.statusCode().value(), body)))))
                .bodyToFlux(SSE_TYPE)
                .filter(event -> event.data() != null)
                .map(event -> ServerSentEvent.builder(event.data()).build()));
    }

    private WebClient webClient(GatewayProperties.Provider provider) {
        if (!StringUtils.hasText(provider.getApiKey())) {
            throw new ProviderException(502, "Provider %s api key is not configured".formatted(provider.getName()));
        }

        return webClients.computeIfAbsent(provider.getName(), ignored -> webClientBuilder.clone()
                .baseUrl(provider.getBaseUrl())
                .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + provider.getApiKey())
                .defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .build());
    }
}
