package com.llmgateway.cost;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.observability.CostBasis;
import com.llmgateway.observability.GatewayObservationFactory;
import com.llmgateway.observability.GatewayObservationSnapshot;
import com.llmgateway.pipeline.GatewayContext;
import java.util.Map;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class GatewayCostService {

    private final GatewayProperties properties;
    private final ObjectMapper objectMapper;
    private final GatewayObservationFactory observationFactory;

    public GatewayCostService(GatewayProperties properties, ObjectMapper objectMapper) {
        this(properties, objectMapper, new GatewayObservationFactory());
    }

    @Autowired
    public GatewayCostService(
            GatewayProperties properties,
            ObjectMapper objectMapper,
            GatewayObservationFactory observationFactory) {
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.observationFactory = observationFactory;
    }

    public Optional<CostRecord> calculate(GatewayContext context, Object responseBody) {
        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        return observe(snapshot, responseBody)
                .filter(cost -> cost.actualCostCalculated() || cost.savedCostCalculated())
                .map(this::toCostRecord);
    }

    public Optional<CostRecord> calculate(GatewayContext context, UsageRecord usage) {
        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        return observe(snapshot, usage)
                .filter(cost -> cost.actualCostCalculated() || cost.savedCostCalculated())
                .map(this::toCostRecord);
    }

    public Optional<CostObservation> observe(GatewayObservationSnapshot snapshot, Object responseBody) {
        Optional<UsageRecord> usage = extractUsage(responseBody);
        if (snapshot.cacheServed()) {
            if (usage.isEmpty()) {
                return Optional.of(notCalculated(snapshot, "NO_USAGE"));
            }
            return costFromUsage(snapshot, usage.get(), false, true);
        }
        if (!snapshot.providerBackedResponse()) {
            return Optional.of(notCalculated(snapshot, "PROVIDER_NOT_BACKED"));
        }
        if (usage.isEmpty()) {
            return Optional.of(notCalculated(snapshot, "NO_USAGE"));
        }
        return costFromUsage(snapshot, usage.get(), true, false);
    }

    public Optional<CostObservation> observe(GatewayObservationSnapshot snapshot, UsageRecord usage) {
        if (snapshot.cacheServed()) {
            return costFromUsage(snapshot, usage, false, true);
        }
        if (!snapshot.providerBackedResponse()) {
            return Optional.of(notCalculated(snapshot, "PROVIDER_NOT_BACKED"));
        }
        return costFromUsage(snapshot, usage, true, false);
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

    private Optional<CostObservation> costFromUsage(
            GatewayObservationSnapshot snapshot,
            UsageRecord usage,
            boolean actualCost,
            boolean savedCost) {
        Optional<GatewayProperties.Provider> provider = pricedProvider(snapshot);
        if (provider.isEmpty()) {
            return Optional.of(notCalculated(snapshot, "NO_PRICING_PROVIDER"));
        }
        GatewayProperties.Pricing pricing = provider.get().getPricing().get(snapshot.pricingModel());
        if (pricing == null || !pricing.complete()) {
            return Optional.of(notCalculated(snapshot, "NO_PRICING"));
        }

        double totalCost = usage.inputTokens() / 1000.0 * pricing.getInputPer1k()
                + usage.outputTokens() / 1000.0 * pricing.getOutputPer1k();
        return Optional.of(new CostObservation(
                usage,
                provider.get().getName(),
                snapshot.pricingModel(),
                actualCost ? totalCost : 0.0,
                savedCost ? totalCost : 0.0,
                actualCost,
                savedCost,
                snapshot.savedCostEstimated(),
                snapshot.costBasis(),
                null));
    }

    private CostObservation notCalculated(GatewayObservationSnapshot snapshot, String reason) {
        return new CostObservation(
                null,
                snapshot.pricingProvider(),
                snapshot.pricingModel(),
                0.0,
                0.0,
                false,
                false,
                false,
                CostBasis.NOT_AVAILABLE,
                reason);
    }

    private CostRecord toCostRecord(CostObservation cost) {
        return new CostRecord(
                cost.usage(),
                cost.pricingProvider(),
                cost.costUsd(),
                cost.savedUsd());
    }

    private Optional<GatewayProperties.Provider> pricedProvider(GatewayObservationSnapshot snapshot) {
        if (snapshot.pricingProvider() == null) {
            return Optional.empty();
        }
        return properties.getProviders().stream()
                .filter(provider -> provider.getName().equals(snapshot.pricingProvider()))
                .findFirst();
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
