package com.llmgateway.semantic;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.llmgateway.config.GatewayProperties;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

public class OpenAiCompatibleEmbeddingClient implements EmbeddingClient {

    private final WebClient webClient;
    private final GatewayProperties.SemanticEmbedding properties;
    private final URI endpoint;
    private final SemanticDependencyGuard guard;
    private final SemanticEmbeddingTelemetry telemetry;

    public OpenAiCompatibleEmbeddingClient(
            WebClient.Builder webClientBuilder,
            GatewayProperties.SemanticEmbedding properties,
            SemanticDependencyGuard guard,
            SemanticEmbeddingTelemetry telemetry) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.guard = Objects.requireNonNull(guard, "guard");
        this.telemetry = Objects.requireNonNull(telemetry, "telemetry");
        this.endpoint = endpoint(properties.getBaseUrl());
        this.webClient = webClientBuilder.clone().build();
    }

    @Override
    public Mono<EmbeddingResult> embed(String model, String input) {
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return guard.execute(
                            SemanticDependency.EMBEDDING,
                            properties.getTimeout(),
                            () -> request(model, input))
                    .doOnSuccess(result -> telemetry.recordSuccess(
                            properties,
                            result,
                            elapsed(start)))
                    .doOnError(error -> telemetry.recordFailure(
                            properties,
                            categoryOf(error),
                            elapsed(start)))
                    .onErrorMap(
                            error -> error instanceof SemanticDependencyException dependencyError
                                    && dependencyError.failure()
                                            == SemanticDependencyFailure.TIMEOUT,
                            error -> new EmbeddingClientException(
                                    EmbeddingErrorCategory.TIMEOUT,
                                    null,
                                    "Embedding provider request timed out",
                                    error));
        });
    }

    private Mono<EmbeddingResult> request(String model, String input) {
        return webClient.post()
                .uri(endpoint)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + properties.getApiKey())
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON)
                .bodyValue(new EmbeddingRequest(
                        model,
                        input,
                        properties.getDimensions(),
                        "float"))
                .exchangeToMono(response -> {
                    if (response.statusCode().isError()) {
                        EmbeddingClientException error = httpError(
                                response.statusCode().value());
                        return response.releaseBody().then(Mono.error(error));
                    }
                    return response.bodyToMono(EmbeddingResponse.class);
                })
                .switchIfEmpty(Mono.error(protocol(
                        "Embedding provider returned an empty response")))
                .map(response -> toResult(model, response))
                .onErrorMap(
                        WebClientRequestException.class,
                        error -> new EmbeddingClientException(
                                EmbeddingErrorCategory.NETWORK,
                                null,
                                "Embedding provider request failed",
                                null))
                .onErrorMap(
                        error -> !(error instanceof EmbeddingClientException),
                        error -> new EmbeddingClientException(
                                EmbeddingErrorCategory.PROTOCOL,
                                null,
                                "Embedding provider returned an invalid response",
                                null));
    }

    private EmbeddingClientException httpError(int status) {
        EmbeddingErrorCategory category;
        if (status == 401 || status == 403) {
            category = EmbeddingErrorCategory.AUTHENTICATION;
        } else if (status == 429) {
            category = EmbeddingErrorCategory.RATE_LIMIT;
        } else if (status >= 400 && status < 500) {
            category = EmbeddingErrorCategory.CLIENT;
        } else {
            category = EmbeddingErrorCategory.SERVER;
        }
        return new EmbeddingClientException(
                category,
                status,
                "Embedding provider returned HTTP " + status + " (" + category + ")",
                null);
    }

    private EmbeddingResult toResult(String requestedModel, EmbeddingResponse response) {
        if (response == null || response.data() == null || response.data().size() != 1) {
            throw protocol("Embedding response must contain exactly one result");
        }
        if (response.model() != null && response.model().isBlank()) {
            throw protocol("Embedding response model must not be blank");
        }

        EmbeddingData data = response.data().getFirst();
        if (data.index() == null
                || data.index() != 0
                || data.embedding() == null
                || data.embedding().isEmpty()) {
            throw protocol("Embedding response result is invalid");
        }
        if (data.embedding().size() != properties.getDimensions()) {
            throw protocol("Embedding response dimensions do not match configuration");
        }

        float[] vector = new float[data.embedding().size()];
        double normSquared = 0;
        for (int index = 0; index < data.embedding().size(); index++) {
            Double value = data.embedding().get(index);
            if (value == null || !Double.isFinite(value)) {
                throw protocol("Embedding response contains a non-finite value");
            }
            vector[index] = value.floatValue();
            if (!Float.isFinite(vector[index])) {
                throw protocol("Embedding response contains a non-finite float value");
            }
            normSquared += (double) vector[index] * vector[index];
        }
        if (normSquared == 0) {
            throw protocol("Embedding response contains a zero vector");
        }

        EmbeddingUsage usage = response.usage();
        if (usage != null
                && ((usage.promptTokens() != null && usage.promptTokens() < 0)
                        || (usage.totalTokens() != null && usage.totalTokens() < 0))) {
            throw protocol("Embedding response token usage must be non-negative");
        }
        Long promptTokens = usage == null
                ? null
                : usage.promptTokens() != null
                        ? usage.promptTokens()
                        : usage.totalTokens();
        return new EmbeddingResult(
                vector,
                properties.getProvider(),
                response.model() == null ? requestedModel : response.model(),
                vector.length,
                promptTokens);
    }

    private String categoryOf(Throwable error) {
        if (error instanceof SemanticDependencyException dependencyError) {
            return dependencyError.failure() == SemanticDependencyFailure.TIMEOUT
                    ? "timeout"
                    : "circuit_open";
        }
        if (error instanceof EmbeddingClientException embeddingError) {
            return embeddingError.category().name().toLowerCase(Locale.ROOT);
        }
        return "unknown";
    }

    private Duration elapsed(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }

    private URI endpoint(String configuredBaseUrl) {
        if (configuredBaseUrl == null || configuredBaseUrl.isBlank()) {
            throw new EmbeddingClientException(
                    EmbeddingErrorCategory.CONFIGURATION,
                    null,
                    "Embedding provider base URL is required",
                    null);
        }
        try {
            String baseUrl = configuredBaseUrl.replaceFirst("/+$", "");
            URI uri = URI.create(baseUrl + "/embeddings");
            if (!uri.isAbsolute()
                    || !("http".equalsIgnoreCase(uri.getScheme())
                            || "https".equalsIgnoreCase(uri.getScheme()))
                    || uri.getHost() == null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null) {
                throw new IllegalArgumentException("invalid embedding endpoint");
            }
            return uri;
        } catch (IllegalArgumentException error) {
            throw new EmbeddingClientException(
                    EmbeddingErrorCategory.CONFIGURATION,
                    null,
                    "Embedding provider base URL is invalid",
                    null);
        }
    }

    private EmbeddingClientException protocol(String message) {
        return new EmbeddingClientException(
                EmbeddingErrorCategory.PROTOCOL,
                null,
                message,
                null);
    }

    private record EmbeddingRequest(
            String model,
            String input,
            int dimensions,
            @JsonProperty("encoding_format") String encodingFormat) {
    }

    private record EmbeddingResponse(
            String model,
            List<EmbeddingData> data,
            EmbeddingUsage usage) {
    }

    private record EmbeddingData(Integer index, List<Double> embedding) {
    }

    private record EmbeddingUsage(
            @JsonProperty("prompt_tokens") Long promptTokens,
            @JsonProperty("total_tokens") Long totalTokens) {
    }
}
