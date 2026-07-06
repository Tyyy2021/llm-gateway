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
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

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
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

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
                .tags(
                        "model", "deepseek-chat",
                        "provider", "cache",
                        "pricing_provider", "deepseek",
                        "cache", "HIT",
                        "basis", "EXACT_CACHED_USAGE")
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
                .tags(
                        "model", "deepseek-chat",
                        "provider", "cache",
                        "pricing_provider", "deepseek",
                        "cache", "COALESCED",
                        "basis", "COALESCED_LEADER_USAGE")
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
    void recordsSemanticHitDecisionSavedCostAndRequestLogContract() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.semanticLookupResult("HIT");
        context.semanticStoreResult("SKIPPED");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("model", "deepseek-chat", "decision", "hit", "reason", "none")
                .counter()
                .count()).isEqualTo(1);
        assertThat(meterRegistry.find("gateway.cost.saved.usd")
                .tags(
                        "model", "deepseek-chat",
                        "provider", "cache",
                        "pricing_provider", "deepseek",
                        "cache", "SEMANTIC_HIT",
                        "basis", "SEMANTIC_COUNTERFACTUAL")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("model", "deepseek-chat", "provider", "cache", "cache", "SEMANTIC_HIT")
                .counter()).isNull();
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.provider()).isEqualTo("cache");
                    assertThat(log.cacheStatus()).isEqualTo("SEMANTIC_HIT");
                    assertThat(log.semanticCacheStatus()).isEqualTo("HIT");
                    assertThat(log.servedBy()).isEqualTo("CACHE");
                    assertThat(log.providerCallAttempted()).isFalse();
                    assertThat(log.providerBackedResponse()).isFalse();
                    assertThat(log.pricingProvider()).isEqualTo("deepseek");
                    assertThat(log.savedCostEstimated()).isTrue();
                    assertThat(log.costBasis()).isEqualTo("SEMANTIC_COUNTERFACTUAL");
                    assertThat(log.costUsd()).isZero();
                    assertThat(log.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void recordsSemanticMissDecisionAndActualCostForProviderBackedResponse() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.semanticLookupResult("MISS");
        context.semanticStoreResult("SUCCESS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("model", "deepseek-chat", "decision", "miss", "reason", "none")
                .counter()
                .count()).isEqualTo(1);
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags(
                        "model", "deepseek-chat",
                        "provider", "deepseek",
                        "pricing_provider", "deepseek",
                        "cache", "SEMANTIC_MISS",
                        "basis", "PROVIDER_USAGE")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.provider()).isEqualTo("deepseek");
                    assertThat(log.semanticCacheStatus()).isEqualTo("MISS");
                    assertThat(log.servedBy()).isEqualTo("PROVIDER");
                    assertThat(log.providerCallAttempted()).isTrue();
                    assertThat(log.providerBackedResponse()).isTrue();
                    assertThat(log.actualUpstreamProvider()).isEqualTo("deepseek");
                    assertThat(log.costUsd()).isCloseTo(0.002, within(1.0e-12));
                    assertThat(log.savedUsd()).isZero();
                });
    }

    @Test
    void recordsSemanticMissProviderFailureWithoutActualCost() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.semanticLookupResult("MISS");
        context.semanticStoreResult("SKIPPED");
        context.providerCallAttempted(true);
        context.upstreamProvider("deepseek");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

        telemetry.recordNonStream(context, 502, null);

        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("model", "deepseek-chat", "decision", "miss", "reason", "none")
                .counter()
                .count()).isEqualTo(1);
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("model", "deepseek-chat", "provider", "deepseek", "cache", "SEMANTIC_MISS")
                .counter()).isNull();
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.provider()).isEqualTo("deepseek");
                    assertThat(log.semanticCacheStatus()).isEqualTo("MISS");
                    assertThat(log.servedBy()).isEqualTo("ERROR");
                    assertThat(log.providerCallAttempted()).isTrue();
                    assertThat(log.providerBackedResponse()).isFalse();
                    assertThat(log.actualUpstreamProvider()).isNull();
                    assertThat(log.costUsd()).isZero();
                    assertThat(log.savedUsd()).isZero();
                    assertThat(log.costNotCalculatedReason()).isEqualTo("PROVIDER_FAILURE");
                });
    }

    @Test
    void recordsSemanticBypassDecisionReasonAndNoSemanticMetricForExactHit() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.semanticLookupResult("BYPASS");
        context.semanticStoreResult("SKIPPED");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("model", "deepseek-chat", "decision", "bypass", "reason", "HIGH_TEMPERATURE")
                .counter()
                .count()).isEqualTo(1);
        assertThat(requestLogService.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("BYPASS");
                    assertThat(log.semanticBypassReason()).isEqualTo("HIGH_TEMPERATURE");
                    assertThat(log.semanticLookupResult()).isEqualTo("BYPASS");
                    assertThat(log.semanticStoreResult()).isEqualTo("SKIPPED");
                });

        GatewayContext exactHit = context();
        exactHit.cacheStatus("HIT");
        exactHit.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));
        telemetry.recordNonStream(exactHit, GatewayResponse.ok(responseBody(100, 50)), null);

        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("model", "deepseek-chat", "decision", "none", "reason", "none")
                .counter()).isNull();
    }

    @Test
    void recordsSemanticLookupAndStoreErrorsSeparately() {
        GatewayContext lookupError = context();
        lookupError.cacheStatus("SEMANTIC_BYPASS");
        lookupError.semanticCacheStatus("BYPASS");
        lookupError.semanticBypassReason("LOOKUP_ERROR");
        lookupError.semanticLookupResult("ERROR");
        lookupError.semanticStoreResult("SKIPPED");

        telemetry.recordNonStream(lookupError, 200, null);

        assertThat(meterRegistry.find("gateway.semantic.cache.errors")
                .tags("model", "deepseek-chat", "operation", "lookup")
                .counter()
                .count()).isEqualTo(1);

        GatewayContext storeError = context();
        storeError.cacheStatus("SEMANTIC_MISS");
        storeError.semanticCacheStatus("MISS");
        storeError.semanticLookupResult("MISS");
        storeError.semanticStoreResult("FAILED");

        telemetry.recordNonStream(storeError, 200, null);

        assertThat(meterRegistry.find("gateway.semantic.cache.errors")
                .tags("model", "deepseek-chat", "operation", "store")
                .counter()
                .count()).isEqualTo(1);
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
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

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
