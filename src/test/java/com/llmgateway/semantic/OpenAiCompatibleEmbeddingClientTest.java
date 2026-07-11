package com.llmgateway.semantic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpHeaders;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class OpenAiCompatibleEmbeddingClientTest {

    private final AtomicReference<String> body = new AtomicReference<>();
    private final AtomicReference<String> authorization = new AtomicReference<>();
    private final AtomicReference<String> requestPath = new AtomicReference<>();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private DisposableServer server;

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.disposeNow();
        }
    }

    @Test
    void postsOpenAiCompatibleRequestAndReturnsUsage() throws Exception {
        server = HttpServer.create()
                .port(0)
                .handle((request, response) -> {
                    authorization.set(request.requestHeaders().get(HttpHeaders.AUTHORIZATION));
                    requestPath.set(request.uri());
                    return request.receive().aggregate().asString()
                            .doOnNext(body::set)
                            .then(response.status(200)
                                    .header("Content-Type", "application/json")
                                    .sendString(Mono.just("""
                                            {"object":"list","model":"text-embedding-v4",
                                             "data":[{"index":0,"embedding":[0.1,0.2]}],
                                             "usage":{"prompt_tokens":7,"total_tokens":7}}
                                            """))
                                    .then());
                })
                .bindNow();

        OpenAiCompatibleEmbeddingClient client = client(server.port(), 2, "secret-test-key");

        StepVerifier.create(client.embed("text-embedding-v4", "hello"))
                .assertNext(result -> {
                    assertThat(result.vector()).containsExactly(0.1f, 0.2f);
                    assertThat(result.promptTokens()).isEqualTo(7L);
                    assertThat(result.provider()).isEqualTo("bailian");
                })
                .verifyComplete();

        JsonNode requestJson = objectMapper.readTree(body.get());
        Set<String> requestFields = new HashSet<>();
        requestJson.fieldNames().forEachRemaining(requestFields::add);

        assertThat(requestPath).hasValue("/v1/embeddings");
        assertThat(requestFields).containsExactlyInAnyOrder(
                "model",
                "input",
                "dimensions",
                "encoding_format");
        assertThat(requestJson.get("model").textValue()).isEqualTo("text-embedding-v4");
        assertThat(requestJson.get("input").textValue()).isEqualTo("hello");
        assertThat(requestJson.get("dimensions").intValue()).isEqualTo(2);
        assertThat(requestJson.get("encoding_format").textValue()).isEqualTo("float");
        assertThat(authorization).hasValue("Bearer secret-test-key");
    }

    @ParameterizedTest
    @CsvSource({
            "401,AUTHENTICATION",
            "403,AUTHENTICATION",
            "429,RATE_LIMIT",
            "400,CLIENT",
            "500,SERVER"
    })
    void mapsHttpStatusWithoutLeakingBody(int status, EmbeddingErrorCategory category) {
        OpenAiCompatibleEmbeddingClient client = clientReturning(
                status,
                "{\"error\":\"secret-test-key hello\"}");

        StepVerifier.create(client.embed("text-embedding-v4", "hello"))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(EmbeddingClientException.class);
                    EmbeddingClientException exception = (EmbeddingClientException) error;
                    assertThat(exception.category()).isEqualTo(category);
                    assertThat(exception.statusCode()).isEqualTo(status);
                    assertThat(exception.getMessage())
                            .doesNotContain("secret-test-key")
                            .doesNotContain("hello");
                })
                .verify();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"data\":[]}",
            "{\"data\":[{\"index\":0,\"embedding\":[0.1,0.2]},{\"index\":1,\"embedding\":[0.3,0.4]}]}",
            "{\"data\":[{\"index\":1,\"embedding\":[0.1,0.2]}]}",
            "{\"data\":[{\"embedding\":[0.1,0.2]}]}",
            "{\"data\":[{\"index\":null,\"embedding\":[0.1,0.2]}]}",
            "{\"data\":[{\"index\":0,\"embedding\":[0.1]}]}",
            "{\"data\":[{\"index\":0,\"embedding\":[0.0,0.0]}]}",
            "{\"model\":\"   \",\"data\":[{\"index\":0,\"embedding\":[0.1,0.2]}]}"
    })
    void rejectsInvalidEmbeddingPayload(String json) {
        StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
                .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                        && exception.category() == EmbeddingErrorCategory.PROTOCOL)
                .verify();
    }

    @Test
    void fallsBackToTotalTokens() {
        String json = """
                {"data":[{"index":0,"embedding":[0.1,0.2]}],
                 "usage":{"total_tokens":9}}
                """;

        StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
                .assertNext(result -> assertThat(result.promptTokens()).isEqualTo(9L))
                .verifyComplete();
    }

    @Test
    void rejectsEmptyResponseBody() {
        StepVerifier.create(clientReturning(200, "")
                        .embed("text-embedding-v4", "hello"))
                .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                        && exception.category() == EmbeddingErrorCategory.PROTOCOL)
                .verify();
    }

    @Test
    void mapsNonFiniteJsonNumberToProtocolError() {
        String json = "{\"data\":[{\"index\":0,\"embedding\":[NaN,0.2]}]}";

        StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
                .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                        && exception.category() == EmbeddingErrorCategory.PROTOCOL)
                .verify();
    }

    @Test
    void mapsMalformedResponseWithoutRetainingBody() {
        String json = "{\"data\":[secret-test-key hello]}";

        StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(EmbeddingClientException.class);
                    EmbeddingClientException exception = (EmbeddingClientException) error;
                    assertThat(exception.category()).isEqualTo(EmbeddingErrorCategory.PROTOCOL);
                    assertThat(exception.getCause()).isNull();
                    assertThat(exception.getMessage())
                            .doesNotContain("secret-test-key")
                            .doesNotContain("hello");
                })
                .verify();
    }

    @Test
    void mapsConnectionFailureToNetworkError() {
        server = HttpServer.create().port(0).bindNow();
        int closedPort = server.port();
        server.disposeNow();
        server = null;

        StepVerifier.create(client(closedPort, 2, "secret-test-key")
                        .embed("text-embedding-v4", "hello"))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(EmbeddingClientException.class);
                    EmbeddingClientException exception = (EmbeddingClientException) error;
                    assertThat(exception.category()).isEqualTo(EmbeddingErrorCategory.NETWORK);
                    assertThat(exception.getCause()).isNull();
                    assertThat(exception.getMessage())
                            .doesNotContain("secret-test-key")
                            .doesNotContain("hello");
                })
                .verify();
    }

    @Test
    void mapsTimeoutWithoutRetrying() {
        AtomicInteger requests = new AtomicInteger();
        server = HttpServer.create()
                .port(0)
                .handle((request, response) -> {
                    requests.incrementAndGet();
                    return Mono.never();
                })
                .bindNow();
        OpenAiCompatibleEmbeddingClient client = client(
                server.port(),
                2,
                "secret-test-key",
                Duration.ofMillis(200));

        StepVerifier.create(client.embed("text-embedding-v4", "hello"))
                .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                        && exception.category() == EmbeddingErrorCategory.TIMEOUT)
                .verify();

        assertThat(requests).hasValue(1);
    }

    private OpenAiCompatibleEmbeddingClient clientReturning(int status, String responseBody) {
        server = HttpServer.create()
                .port(0)
                .handle((request, response) -> response.status(status)
                        .header("Content-Type", "application/json")
                        .sendString(Mono.just(responseBody))
                        .then())
                .bindNow();
        return client(server.port(), 2, "secret-test-key");
    }

    private OpenAiCompatibleEmbeddingClient client(int port, int dimensions, String apiKey) {
        return client(port, dimensions, apiKey, Duration.ofSeconds(1));
    }

    private OpenAiCompatibleEmbeddingClient client(
            int port,
            int dimensions,
            String apiKey,
            Duration timeout) {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.SemanticEmbedding embedding =
                properties.getCache().getSemantic().getEmbedding();
        embedding.setType("openai-compatible");
        embedding.setProvider("bailian");
        embedding.setBaseUrl("http://127.0.0.1:" + port + "/v1/");
        embedding.setApiKey(apiKey);
        embedding.setModel("text-embedding-v4");
        embedding.setDimensions(dimensions);
        embedding.setSpaceId("qwen-text-embedding-v4-" + dimensions + "-v1");
        embedding.setTimeout(timeout);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        return new OpenAiCompatibleEmbeddingClient(
                WebClient.builder(),
                embedding,
                new SemanticDependencyGuard(properties, registry),
                new SemanticEmbeddingTelemetry(registry));
    }
}
