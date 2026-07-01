package com.llmgateway.router;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.provider.ProviderRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class ModelAliasProviderRouter implements ProviderRouter {

    private final GatewayProperties properties;
    private final ProviderRegistry providerRegistry;
    private final MeterRegistry meterRegistry;
    private final ConcurrentMap<String, SmoothWeightState> smoothWeightStates = new ConcurrentHashMap<>();

    public ModelAliasProviderRouter(
            GatewayProperties properties,
            ProviderRegistry providerRegistry,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.providerRegistry = providerRegistry;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public Mono<RoutingDecision> route(ChatRequest request) {
        List<GatewayProperties.Provider> candidates = providerRegistry.enabledProviders().stream()
                .filter(provider -> provider.getModels().contains(request.getModel()))
                .toList();
        if (candidates.isEmpty()) {
            return Mono.error(new GatewayException(
                    HttpStatus.BAD_REQUEST,
                    "model_not_supported",
                    "No enabled provider supports model: " + request.getModel()));
        }

        String strategy = properties.getRouting().getStrategy();
        RoutingDecision decision = switch (strategy) {
            case "weighted" -> weightedDecision(request, candidates, strategy);
            case "model-alias" -> firstMatchDecision(candidates, strategy);
            default -> throw new GatewayException(
                    HttpStatus.BAD_REQUEST,
                    "unsupported_routing_strategy",
                    "Unsupported routing strategy: " + strategy);
        };

        meterRegistry.counter(
                "gateway.routing.decisions",
                "strategy", strategy,
                "model", request.getModel(),
                "provider", decision.primary().getName()
        ).increment();
        return Mono.just(decision);
    }

    private RoutingDecision firstMatchDecision(List<GatewayProperties.Provider> candidates, String strategy) {
        GatewayProperties.Provider primary = candidates.getFirst();
        List<GatewayProperties.Provider> fallbacks = candidates.stream()
                .skip(1)
                .toList();
        return new RoutingDecision(primary, fallbacks, strategy);
    }

    private RoutingDecision weightedDecision(
            ChatRequest request,
            List<GatewayProperties.Provider> candidates,
            String strategy) {
        List<GatewayProperties.Provider> weightedCandidates = candidates.stream()
                .filter(provider -> provider.getWeight() > 0)
                .toList();
        GatewayProperties.Provider primary = weightedCandidates.isEmpty()
                ? candidates.getFirst()
                : selectSmoothWeighted(request.getModel(), weightedCandidates);
        List<GatewayProperties.Provider> fallbacks = candidates.stream()
                .filter(provider -> !provider.getName().equals(primary.getName()))
                .sorted(Comparator
                        .comparingInt(GatewayProperties.Provider::getWeight)
                        .reversed())
                .toList();
        return new RoutingDecision(primary, fallbacks, strategy);
    }

    private GatewayProperties.Provider selectSmoothWeighted(
            String model,
            List<GatewayProperties.Provider> candidates) {
        String stateKey = model + ":" + candidates.stream()
                .map(provider -> provider.getName() + "=" + provider.getWeight())
                .reduce((left, right) -> left + "," + right)
                .orElse("");
        SmoothWeightState state = smoothWeightStates.computeIfAbsent(stateKey, ignored -> new SmoothWeightState());
        return state.select(candidates);
    }

    private static final class SmoothWeightState {
        private final Map<String, Integer> currentWeights = new ConcurrentHashMap<>();

        private synchronized GatewayProperties.Provider select(List<GatewayProperties.Provider> candidates) {
            int totalWeight = candidates.stream()
                    .mapToInt(GatewayProperties.Provider::getWeight)
                    .sum();
            GatewayProperties.Provider selected = null;
            int selectedCurrentWeight = Integer.MIN_VALUE;
            List<String> activeProviderNames = new ArrayList<>();

            for (GatewayProperties.Provider candidate : candidates) {
                activeProviderNames.add(candidate.getName());
                int currentWeight = currentWeights.merge(
                        candidate.getName(),
                        candidate.getWeight(),
                        Integer::sum);
                if (selected == null || currentWeight > selectedCurrentWeight) {
                    selected = candidate;
                    selectedCurrentWeight = currentWeight;
                }
            }

            currentWeights.keySet().removeIf(providerName -> !activeProviderNames.contains(providerName));
            currentWeights.computeIfPresent(
                    selected.getName(),
                    (ignored, currentWeight) -> currentWeight - totalWeight);
            return selected;
        }
    }
}
