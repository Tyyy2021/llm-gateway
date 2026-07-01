package com.llmgateway.provider;

import com.llmgateway.config.GatewayProperties;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class ProviderRegistry {

    private final GatewayProperties properties;
    private final Map<String, LlmProvider> providersByType;

    public ProviderRegistry(GatewayProperties properties, List<LlmProvider> providers) {
        this.properties = properties;
        this.providersByType = providers.stream()
                .collect(Collectors.toUnmodifiableMap(
                        provider -> normalize(provider.type()),
                        Function.identity()));
    }

    public List<GatewayProperties.Provider> enabledProviders() {
        return properties.getProviders().stream()
                .filter(GatewayProperties.Provider::isEnabled)
                .toList();
    }

    public LlmProvider providerFor(GatewayProperties.Provider provider) {
        LlmProvider implementation = providersByType.get(normalize(provider.getType()));
        if (implementation == null) {
            throw new ProviderException(502, "Unsupported provider type: " + provider.getType());
        }
        return implementation;
    }

    public Mono<Object> models() {
        List<Map<String, String>> models = enabledProviders().stream()
                .flatMap(provider -> provider.getModels().stream()
                        .map(model -> Map.of(
                                "id", model,
                                "object", "model",
                                "owned_by", provider.getName())))
                .toList();
        return Mono.just(Map.of("object", "list", "data", models));
    }

    private static String normalize(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }
}
