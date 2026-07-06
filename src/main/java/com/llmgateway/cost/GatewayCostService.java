package com.llmgateway.cost;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.router.RoutingDecision;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class GatewayCostService {

    private final GatewayProperties properties;
    private final ObjectMapper objectMapper;

    public GatewayCostService(GatewayProperties properties, ObjectMapper objectMapper) {
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public Optional<CostRecord> calculate(GatewayContext context, Object responseBody) {
        Optional<UsageRecord> usage = extractUsage(responseBody);
        Optional<GatewayProperties.Provider> provider = pricedProvider(context);
        if (usage.isEmpty() || provider.isEmpty()) {
            return Optional.empty();
        }

        GatewayProperties.Pricing pricing = provider.get().getPricing().get(context.request().getModel());
        if (pricing == null || !pricing.complete()) {
            return Optional.empty();
        }

        double totalCost = usage.get().inputTokens() / 1000.0 * pricing.getInputPer1k()
                + usage.get().outputTokens() / 1000.0 * pricing.getOutputPer1k();
        boolean savedCost = savedCostStatus(context);
        return Optional.of(new CostRecord(
                usage.get(),
                provider.get().getName(),
                savedCost ? 0.0 : totalCost,
                savedCost ? totalCost : 0.0));
    }

    public Optional<CostRecord> calculate(GatewayContext context, UsageRecord usage) {
        Optional<GatewayProperties.Provider> provider = pricedProvider(context);
        if (provider.isEmpty()) {
            return Optional.empty();
        }

        GatewayProperties.Pricing pricing = provider.get().getPricing().get(context.request().getModel());
        if (pricing == null || !pricing.complete()) {
            return Optional.empty();
        }

        double totalCost = usage.inputTokens() / 1000.0 * pricing.getInputPer1k()
                + usage.outputTokens() / 1000.0 * pricing.getOutputPer1k();
        boolean savedCost = savedCostStatus(context);
        return Optional.of(new CostRecord(
                usage,
                provider.get().getName(),
                savedCost ? 0.0 : totalCost,
                savedCost ? totalCost : 0.0));
    }

    public Optional<UsageRecord> extractUsage(Object responseBody) {
        if (!(responseBody instanceof Map<?, ?> responseMap)) {
            return Optional.empty();
        }
        Object usageNode = responseMap.get("usage");
        if (!(usageNode instanceof Map<?, ?> usageMap)) {
            return Optional.empty();
        }

        Optional<Integer> inputTokens = intField(usageMap, "prompt_tokens")
                .or(() -> intField(usageMap, "input_tokens"));
        Optional<Integer> outputTokens = intField(usageMap, "completion_tokens")
                .or(() -> intField(usageMap, "output_tokens"));
        if (inputTokens.isEmpty() || outputTokens.isEmpty()) {
            return Optional.empty();
        }

        int totalTokens = intField(usageMap, "total_tokens")
                .orElse(inputTokens.get() + outputTokens.get());
        return Optional.of(new UsageRecord(inputTokens.get(), outputTokens.get(), totalTokens));
    }

    public Optional<UsageRecord> extractUsageFromJson(String json) {
        if (json == null || json.isBlank() || "[DONE]".equals(json.trim())) {
            return Optional.empty();
        }
        try {
            return extractUsage(objectMapper.readValue(json, Map.class));
        } catch (JsonProcessingException ex) {
            return Optional.empty();
        }
    }

    private Optional<GatewayProperties.Provider> pricedProvider(GatewayContext context) {
        Optional<RoutingDecision> routingDecision = context.routingDecision();
        if (routingDecision.isEmpty()) {
            return Optional.empty();
        }

        String providerName = savedCostStatus(context)
                ? routingDecision.get().primary().getName()
                : context.upstreamProvider().orElse(routingDecision.get().primary().getName());

        return routeCandidates(routingDecision.get()).stream()
                .filter(provider -> provider.getName().equals(providerName))
                .findFirst()
                .or(() -> properties.getProviders().stream()
                        .filter(provider -> provider.getName().equals(providerName))
                        .findFirst());
    }

    private List<GatewayProperties.Provider> routeCandidates(RoutingDecision routingDecision) {
        List<GatewayProperties.Provider> candidates = new ArrayList<>();
        candidates.add(routingDecision.primary());
        candidates.addAll(routingDecision.fallbacks());
        return candidates;
    }

    private boolean savedCostStatus(GatewayContext context) {
        return "HIT".equals(context.cacheStatus()) || "COALESCED".equals(context.cacheStatus());
    }

    private Optional<Integer> intField(Map<?, ?> map, String field) {
        Object value = map.get(field);
        if (value instanceof Number number) {
            return Optional.of(number.intValue());
        }
        if (value instanceof String stringValue) {
            try {
                return Optional.of(Integer.parseInt(stringValue));
            } catch (NumberFormatException ignored) {
                return Optional.empty();
            }
        }
        return Optional.empty();
    }
}
