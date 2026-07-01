package com.llmgateway.router;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.provider.ProviderRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

class ModelAliasProviderRouterTest {

    @Test
    void routesToFirstProviderThatSupportsModel() {
        GatewayProperties properties = properties();
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");

        StepVerifier.create(router.route(request))
                .expectNextMatches(decision -> decision.primary().getName().equals("deepseek")
                        && decision.fallbacks().size() == 1
                        && decision.fallbacks().getFirst().getName().equals("backup"))
                .verifyComplete();
    }

    @Test
    void rejectsUnsupportedModel() {
        GatewayProperties properties = properties();
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        ChatRequest request = new ChatRequest();
        request.setModel("unknown-model");

        StepVerifier.create(router.route(request))
                .expectErrorMatches(error -> error instanceof GatewayException gatewayException
                        && gatewayException.status().value() == 400
                        && gatewayException.type().equals("model_not_supported"))
                .verify();
    }

    @Test
    void weightedStrategyUsesSmoothWeightedPrimarySelection() {
        GatewayProperties properties = properties();
        properties.getRouting().setStrategy("weighted");
        properties.getProviders().get(0).setWeight(2);
        properties.getProviders().get(1).setWeight(1);
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");

        StepVerifier.create(router.route(request).map(decision -> decision.primary().getName()))
                .expectNext("deepseek")
                .verifyComplete();
        StepVerifier.create(router.route(request).map(decision -> decision.primary().getName()))
                .expectNext("backup")
                .verifyComplete();
        StepVerifier.create(router.route(request).map(decision -> decision.primary().getName()))
                .expectNext("deepseek")
                .verifyComplete();
    }

    @Test
    void weightedStrategyKeepsZeroWeightProviderAsFallbackOnly() {
        GatewayProperties properties = properties();
        properties.getRouting().setStrategy("weighted");
        properties.getProviders().get(0).setWeight(0);
        properties.getProviders().get(1).setWeight(100);
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");

        StepVerifier.create(router.route(request))
                .expectNextMatches(decision -> decision.primary().getName().equals("backup")
                        && decision.fallbacks().size() == 1
                        && decision.fallbacks().getFirst().getName().equals("deepseek"))
                .verifyComplete();
    }

    private GatewayProperties properties() {
        GatewayProperties properties = new GatewayProperties();
        properties.getProviders().clear();
        properties.getProviders().add(provider("deepseek", "deepseek-chat"));
        properties.getProviders().add(provider("backup", "deepseek-chat"));
        properties.getProviders().add(provider("openai", "gpt-4o-mini"));
        return properties;
    }

    private GatewayProperties.Provider provider(String name, String model) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(name);
        provider.setType("openai-compatible");
        provider.setBaseUrl("http://localhost");
        provider.setModels(List.of(model));
        return provider;
    }
}
