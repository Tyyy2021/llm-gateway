package com.llmgateway.cost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.observability.CostBasis;
import com.llmgateway.observability.GatewayObservationFactory;
import com.llmgateway.observability.GatewayObservationSnapshot;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.router.RoutingDecision;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class GatewayCostServiceTest {

    private final GatewayProperties properties = new GatewayProperties();
    private final GatewayCostService costService = new GatewayCostService(properties, new ObjectMapper());

    @Test
    void extractsOpenAiCompatibleUsage() {
        assertThat(costService.extractUsage(responseBody(12, 7)))
                .hasValue(new UsageRecord(12, 7, 19));
    }

    @Test
    void extractsUsageFromStreamChunkJson() {
        String json = """
                {"id":"chunk","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":7,"total_tokens":19}}""";

        assertThat(costService.extractUsageFromJson(json))
                .hasValue(new UsageRecord(12, 7, 19));
        assertThat(costService.extractUsageFromJson("[DONE]")).isEmpty();
        assertThat(costService.extractUsageFromJson("{bad-json")).isEmpty();
    }

    @Test
    void calculatesActualCostForUpstreamCall() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider, "MISS");
        context.upstreamProvider("deepseek");
        context.actualUpstreamProvider("deepseek");
        context.providerBackedResponse(true);

        assertThat(costService.calculate(context, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.pricedProvider()).isEqualTo("deepseek");
                    assertThat(cost.usage()).isEqualTo(new UsageRecord(100, 50, 150));
                    assertThat(cost.costUsd()).isCloseTo(0.002, within(1.0e-12));
                    assertThat(cost.savedUsd()).isZero();
                });
    }

    @Test
    void calculatesSavedCostForCacheHitAgainstPrimaryProvider() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider, "HIT");

        assertThat(costService.calculate(context, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.pricedProvider()).isEqualTo("deepseek");
                    assertThat(cost.costUsd()).isZero();
                    assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void calculatesSavedCostForCoalescedSingleFlightRequest() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider, "COALESCED");

        assertThat(costService.calculate(context, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.pricedProvider()).isEqualTo("deepseek");
                    assertThat(cost.costUsd()).isZero();
                    assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void calculatesEstimatedSavedCostForSemanticHitWithoutActualProviderCost() {
        GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(primary);
        GatewayContext context = context(primary, "SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");

        assertThat(costService.calculate(context, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.pricedProvider()).isEqualTo("deepseek");
                    assertThat(cost.costUsd()).isZero();
                    assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });

        GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);
        assertThat(costService.observe(snapshot, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.actualCostCalculated()).isFalse();
                    assertThat(cost.savedCostCalculated()).isTrue();
                    assertThat(cost.savedCostEstimated()).isTrue();
                    assertThat(cost.costBasis()).isEqualTo(CostBasis.SEMANTIC_COUNTERFACTUAL);
                    assertThat(cost.pricingProvider()).isEqualTo("deepseek");
                    assertThat(cost.costUsd()).isZero();
                    assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void semanticHitWithUsageInCachedBodyNeverCountsAsActualCost() {
        GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(primary);
        GatewayContext context = context(primary, "SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.providerBackedResponse(false);

        GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);

        assertThat(costService.observe(snapshot, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.actualCostCalculated()).isFalse();
                    assertThat(cost.savedCostCalculated()).isTrue();
                    assertThat(cost.costUsd()).isZero();
                    assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void semanticMissRequiresProviderBackedResponseForActualCost() {
        GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(primary);
        GatewayContext context = context(primary, "SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.providerCallAttempted(true);

        GatewayObservationSnapshot failureSnapshot = new GatewayObservationFactory().snapshot(context, 502);
        assertThat(costService.observe(failureSnapshot, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.actualCostCalculated()).isFalse();
                    assertThat(cost.savedCostCalculated()).isFalse();
                    assertThat(cost.notCalculatedReason()).isEqualTo("PROVIDER_NOT_BACKED");
                });

        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");
        GatewayObservationSnapshot successSnapshot = new GatewayObservationFactory().snapshot(context, 200);
        assertThat(costService.observe(successSnapshot, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.actualCostCalculated()).isTrue();
                    assertThat(cost.savedCostCalculated()).isFalse();
                    assertThat(cost.costUsd()).isCloseTo(0.002, within(1.0e-12));
                    assertThat(cost.savedUsd()).isZero();
                });
    }

    @Test
    void semanticBypassProviderSuccessCountsActualCost() {
        GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(primary);
        GatewayContext context = context(primary, "SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);

        assertThat(costService.observe(snapshot, responseBody(100, 50)))
                .hasValueSatisfying(cost -> {
                    assertThat(cost.actualCostCalculated()).isTrue();
                    assertThat(cost.costUsd()).isCloseTo(0.002, within(1.0e-12));
                    assertThat(cost.savedUsd()).isZero();
                    assertThat(cost.costBasis()).isEqualTo(CostBasis.PROVIDER_USAGE);
                });
    }

    @Test
    void skipsWhenUsageOrPricingIsMissing() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        GatewayContext context = context(provider, "MISS");

        assertThat(costService.calculate(context, Map.of("id", "no-usage"))).isEmpty();
        provider.setPricing(Map.of());
        assertThat(costService.calculate(context, responseBody(100, 50))).isEmpty();
    }

    private GatewayContext context(GatewayProperties.Provider provider, String cacheStatus) {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.cacheStatus(cacheStatus);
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
}
