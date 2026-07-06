package com.llmgateway.observability;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.cost.GatewayCostService;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.router.RoutingDecision;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class GatewayTelemetryTest {

    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    private final CapturingRequestLogService requestLogService = new CapturingRequestLogService();
    private final GatewayProperties properties = new GatewayProperties();
    private final GatewayTelemetry telemetry = new GatewayTelemetry(
            meterRegistry,
            requestLogService,
            new GatewayCostService(properties, new com.fasterxml.jackson.databind.ObjectMapper()));

    @Test
    void recordsNonStreamRequestMetricsAndLog() {
        GatewayContext context = context();
        context.cacheStatus("MISS");
        context.apiKey(new ApiKeyInfo("dev-key", "local-dev", 5, 10));
        context.routingDecision(decision("deepseek"));
        context.upstreamProvider("deepseek");

        telemetry.recordNonStream(context, 200, null);

        assertThat(meterRegistry.find("gateway.requests")
                .tags(
                        "model", "deepseek-chat",
                        "provider", "deepseek",
                        "status", "200",
                        "outcome", "success",
                        "cache", "MISS")
                .counter()
                .count()).isEqualTo(1);
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.requestId()).isEqualTo(context.requestId());
                    assertThat(log.keyId()).isEqualTo("dev-key");
                    assertThat(log.tenant()).isEqualTo("local-dev");
                    assertThat(log.provider()).isEqualTo("deepseek");
                    assertThat(log.status()).isEqualTo(200);
                });
    }

    @Test
    void recordsNonStreamCostMetricsAndLogFields() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("MISS");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));
        context.upstreamProvider("deepseek");

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.tokens")
                .tags("model", "deepseek-chat", "provider", "deepseek", "direction", "input", "cache", "MISS")
                .counter()
                .count()).isEqualTo(100);
        assertThat(meterRegistry.find("gateway.tokens")
                .tags("model", "deepseek-chat", "provider", "deepseek", "direction", "output", "cache", "MISS")
                .counter()
                .count()).isEqualTo(50);
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("model", "deepseek-chat", "provider", "deepseek", "cache", "MISS")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.inputTokens()).isEqualTo(100);
                    assertThat(log.outputTokens()).isEqualTo(50);
                    assertThat(log.costUsd()).isCloseTo(0.002, within(1.0e-12));
                    assertThat(log.savedUsd()).isZero();
                });
    }

    @Test
    void recordsSavedCostForCacheHit() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("HIT");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.cost.saved.usd")
                .tags("model", "deepseek-chat", "provider", "deepseek", "cache", "HIT")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("model", "deepseek-chat", "provider", "deepseek", "cache", "HIT")
                .counter()).isNull();
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.provider()).isEqualTo("cache");
                    assertThat(log.costUsd()).isZero();
                    assertThat(log.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void recordsSavedCostForCoalescedSingleFlightRequest() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("COALESCED");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.cache.coalesced")
                .tags("model", "deepseek-chat")
                .counter()
                .count()).isEqualTo(1);
        assertThat(meterRegistry.find("gateway.cost.saved.usd")
                .tags("model", "deepseek-chat", "provider", "deepseek", "cache", "COALESCED")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.provider()).isEqualTo("cache");
                    assertThat(log.cacheStatus()).isEqualTo("COALESCED");
                    assertThat(log.costUsd()).isZero();
                    assertThat(log.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void recordsStreamCompletionOnce() {
        GatewayContext context = context();
        context.apiKey(new ApiKeyInfo("dev-key", "local-dev", 5, 10));
        context.routingDecision(decision("deepseek"));
        context.upstreamProvider("deepseek");

        Flux<ServerSentEvent<String>> stream = telemetry.instrumentStream(
                context,
                Flux.just(ServerSentEvent.builder("chunk").build()));

        StepVerifier.create(stream.map(ServerSentEvent::data))
                .expectNext("chunk")
                .verifyComplete();

        assertThat(meterRegistry.find("gateway.stream.requests")
                .tags(
                        "model", "deepseek-chat",
                        "provider", "deepseek",
                        "status", "200",
                        "terminal", "complete")
                .counter()
                .count()).isEqualTo(1);
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.requestId()).isEqualTo(context.requestId());
                    assertThat(log.provider()).isEqualTo("deepseek");
                    assertThat(log.status()).isEqualTo(200);
                });
    }

    @Test
    void recordsStreamCostWhenUsageChunkIsPresent() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));
        context.upstreamProvider("deepseek");

        Flux<ServerSentEvent<String>> stream = telemetry.instrumentStream(
                context,
                Flux.just(
                        ServerSentEvent.builder("{\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}").build(),
                        ServerSentEvent.builder("{\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":50,\"total_tokens\":150}}").build(),
                        ServerSentEvent.builder("[DONE]").build()));

        StepVerifier.create(stream.map(ServerSentEvent::data))
                .expectNextCount(3)
                .verifyComplete();

        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("model", "deepseek-chat", "provider", "deepseek", "cache", "BYPASS")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.inputTokens()).isEqualTo(100);
                    assertThat(log.outputTokens()).isEqualTo(50);
                    assertThat(log.costUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    private GatewayContext context() {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        return GatewayContext.create(request, HttpHeaders.EMPTY);
    }

    private RoutingDecision decision(String providerName) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(providerName);
        provider.setBaseUrl("https://api.example.com");
        provider.setModels(List.of("deepseek-chat"));
        return new RoutingDecision(provider, List.of(), "model-alias");
    }

    private GatewayProperties.Provider pricedProvider(String providerName, double inputPer1k, double outputPer1k) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(providerName);
        provider.setBaseUrl("https://api.example.com");
        provider.setModels(List.of("deepseek-chat"));
        GatewayProperties.Pricing pricing = new GatewayProperties.Pricing();
        pricing.setInputPer1k(inputPer1k);
        pricing.setOutputPer1k(outputPer1k);
        provider.setPricing(Map.of("deepseek-chat", pricing));
        return provider;
    }

    private Map<String, Object> responseBody(int inputTokens, int outputTokens) {
        return Map.of("usage", Map.of(
                "prompt_tokens", inputTokens,
                "completion_tokens", outputTokens,
                "total_tokens", inputTokens + outputTokens));
    }

    private static final class CapturingRequestLogService implements RequestLogService {
        private final List<RequestLog> logs = new ArrayList<>();

        @Override
        public void publish(RequestLog requestLog) {
            logs.add(requestLog);
        }
    }
}
