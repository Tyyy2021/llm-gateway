package com.llmgateway.observability;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.cost.GatewayCostService;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayResponseHeaderFactory;
import com.llmgateway.router.RoutingDecision;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class GatewayObservabilityContractTest {

    private final GatewayProperties properties = new GatewayProperties();
    private final GatewayObservationFactory observationFactory = new GatewayObservationFactory();
    private final GatewayCostService costService = new GatewayCostService(properties, new ObjectMapper());
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    private final CapturingRequestLogService logs = new CapturingRequestLogService();
    private final GatewayTelemetry telemetry = new GatewayTelemetry(
            meterRegistry,
            logs,
            costService,
            observationFactory);
    private final GatewayResponseHeaderFactory headerFactory = new GatewayResponseHeaderFactory(observationFactory);

    @Test
    void semanticHitIsConsistentAcrossSnapshotCostMetricsLogAndHeaders() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider);
        context.cacheStatus("SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.semanticLookupResult("HIT");
        context.semanticStoreResult("SKIPPED");

        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);
        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(snapshot.cacheServed()).isTrue();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.CACHE);
        assertThat(headers.getFirst("x-gateway-provider")).isNull();
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("cache");
        assertThat(meterRegistry.find("gateway.cost.saved.usd")
                .tags("cache", "SEMANTIC_HIT", "provider", "cache", "pricing_provider", "deepseek")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("cache", "SEMANTIC_HIT", "provider", "cache")
                .counter()).isNull();
        assertThat(logs.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("HIT");
                    assertThat(log.servedBy()).isEqualTo("CACHE");
                    assertThat(log.providerBackedResponse()).isFalse();
                    assertThat(log.savedCostEstimated()).isTrue();
                });
    }

    @Test
    void semanticMissProviderSuccessIsConsistentAcrossAllSurfaces() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider);
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.semanticLookupResult("MISS");
        context.semanticStoreResult("SUCCESS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);
        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(snapshot.cacheServed()).isFalse();
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.PROVIDER);
        assertThat(headers.getFirst("x-gateway-provider")).isEqualTo("deepseek");
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("provider");
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("cache", "SEMANTIC_MISS", "provider", "deepseek", "pricing_provider", "deepseek")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(logs.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("MISS");
                    assertThat(log.servedBy()).isEqualTo("PROVIDER");
                    assertThat(log.providerCallAttempted()).isTrue();
                    assertThat(log.providerBackedResponse()).isTrue();
                    assertThat(log.costUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void semanticBypassProviderSuccessPreservesBypassReasonEverywhere() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider);
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.semanticLookupResult("BYPASS");
        context.semanticStoreResult("SKIPPED");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);
        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-semantic-bypass-reason")).isEqualTo("HIGH_TEMPERATURE");
        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("decision", "bypass", "reason", "HIGH_TEMPERATURE", "model", "deepseek-chat")
                .counter()
                .count()).isEqualTo(1);
        assertThat(logs.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("BYPASS");
                    assertThat(log.semanticBypassReason()).isEqualTo("HIGH_TEMPERATURE");
                    assertThat(log.semanticLookupResult()).isEqualTo("BYPASS");
                    assertThat(log.semanticStoreResult()).isEqualTo("SKIPPED");
                });
    }

    private GatewayContext context(GatewayProperties.Provider provider) {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));
        return context;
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
