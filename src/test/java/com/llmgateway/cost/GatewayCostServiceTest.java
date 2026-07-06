package com.llmgateway.cost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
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
