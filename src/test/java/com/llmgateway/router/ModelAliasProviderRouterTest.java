package com.llmgateway.router;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.provider.ProviderRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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

    @Test
    void costAwareStrategyChoosesLowestEstimatedCost() {
        GatewayProperties properties = properties();
        properties.getRouting().setStrategy("cost-aware");
        properties.getRouting().setDefaultOutputTokens(1000);
        GatewayProperties.Provider premium = properties.getProviders().get(0);
        GatewayProperties.Provider cheap = properties.getProviders().get(1);
        premium.setPricing(Map.of("deepseek-chat", pricing(0.0001, 0.0020)));
        cheap.setPricing(Map.of("deepseek-chat", pricing(0.0004, 0.0006)));
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        ChatRequest request = request("deepseek-chat");
        request.setMaxTokens(1000);

        StepVerifier.create(router.route(request))
                .expectNextMatches(decision -> decision.primary().getName().equals("backup")
                        && decision.fallbacks().getFirst().getName().equals("deepseek"))
                .verifyComplete();
    }

    @Test
    void costAwareStrategyKeepsUnpricedProvidersAsFallbacks() {
        GatewayProperties properties = properties();
        properties.getRouting().setStrategy("cost-aware");
        properties.getProviders().get(0).setPricing(Map.of("deepseek-chat", pricing(0.0002, 0.0008)));
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        StepVerifier.create(router.route(request("deepseek-chat")))
                .expectNextMatches(decision -> decision.primary().getName().equals("deepseek")
                        && decision.fallbacks().getFirst().getName().equals("backup"))
                .verifyComplete();
    }

    @Test
    void costAwareStrategyPreservesConfiguredOrderForEqualCosts() {
        GatewayProperties properties = properties();
        properties.getRouting().setStrategy("cost-aware");
        properties.getProviders().get(0).setPricing(Map.of("deepseek-chat", pricing(0.0002, 0.0008)));
        properties.getProviders().get(1).setPricing(Map.of("deepseek-chat", pricing(0.0002, 0.0008)));
        ModelAliasProviderRouter router = new ModelAliasProviderRouter(
                properties,
                new ProviderRegistry(properties, List.of()),
                new SimpleMeterRegistry());

        StepVerifier.create(router.route(request("deepseek-chat")))
                .expectNextMatches(decision -> decision.primary().getName().equals("deepseek")
                        && decision.fallbacks().getFirst().getName().equals("backup"))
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

    private GatewayProperties.Pricing pricing(double inputPer1k, double outputPer1k) {
        GatewayProperties.Pricing pricing = new GatewayProperties.Pricing();
        pricing.setInputPer1k(inputPer1k);
        pricing.setOutputPer1k(outputPer1k);
        return pricing;
    }

    private ChatRequest request(String model) {
        ChatRequest request = new ChatRequest();
        request.setModel(model);
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("hello");
        request.setMessages(new ArrayList<>(List.of(message)));
        return request;
    }
}
