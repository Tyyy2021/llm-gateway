package com.llmgateway.semantic;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class DefaultSemanticCacheTest {

    private static final Instant NOW = Instant.parse("2026-07-06T09:00:00Z");

    @Test
    void disabledSemanticCacheIsNotCacheable() {
        GatewayProperties properties = properties(false);
        DefaultSemanticCache cache = cache(properties);
        GatewayContext context = context(request("gateway cache saves cost"), "tenant-a");

        assertThat(cache.isCacheable(context)).isFalse();
        assertThat(context.semanticBypassReason()).contains(SemanticBypassReason.DISABLED.name());
    }

    @Test
    void rejectsUnsupportedRequestShapesConservatively() {
        DefaultSemanticCache cache = cache(properties(true));

        ChatRequest highTemperature = request("gateway cache saves cost");
        highTemperature.setTemperature(0.9);
        assertThat(cache.isCacheable(context(highTemperature, "tenant-a"))).isFalse();

        ChatRequest highTopP = request("gateway cache saves cost");
        highTopP.setTopP(0.9);
        assertThat(cache.isCacheable(context(highTopP, "tenant-a"))).isFalse();

        ChatRequest multipleN = request("gateway cache saves cost");
        multipleN.setN(2);
        assertThat(cache.isCacheable(context(multipleN, "tenant-a"))).isFalse();

        ChatRequest tools = request("gateway cache saves cost");
        tools.setTools(List.of(Map.of("type", "function")));
        assertThat(cache.isCacheable(context(tools, "tenant-a"))).isFalse();

        ChatRequest unsupportedExtra = request("gateway cache saves cost");
        unsupportedExtra.putExtra("response_format", Map.of("type", "json_object"));
        assertThat(cache.isCacheable(context(unsupportedExtra, "tenant-a"))).isFalse();

        ChatRequest maxTokens = request("gateway cache saves cost");
        maxTokens.setMaxTokens(50);
        assertThat(cache.isCacheable(context(maxTokens, "tenant-a"))).isFalse();

        ChatRequest stop = request("gateway cache saves cost");
        stop.putExtra("stop", List.of("\\n"));
        assertThat(cache.isCacheable(context(stop, "tenant-a"))).isFalse();

        ChatRequest seed = request("gateway cache saves cost");
        seed.putExtra("seed", 1234);
        assertThat(cache.isCacheable(context(seed, "tenant-a"))).isFalse();
    }

    @Test
    void lookupHitsOnlyAboveThresholdInSameTenantAndModelNamespace() {
        GatewayProperties properties = properties(true);
        DefaultSemanticCache cache = cache(properties);
        GatewayContext stored = context(request("gateway semantic cache saves model cost"), "tenant-a");
        stored.providerBackedResponse(true);

        StepVerifier.create(cache.store(stored, GatewayResponse.ok(Map.of("answer", "cached"))))
                .verifyComplete();

        StepVerifier.create(cache.lookup(context(request("gateway semantic cache saves model cost"), "tenant-a")))
                .assertNext(lookup -> {
                    assertThat(lookup.hit()).isTrue();
                    assertThat(lookup.cached()).isEqualTo(Map.of("answer", "cached"));
                    assertThat(lookup.similarity()).isGreaterThanOrEqualTo(0.95f);
                })
                .verifyComplete();

        StepVerifier.create(cache.lookup(context(request("gateway semantic cache saves model cost"), "tenant-b")))
                .assertNext(lookup -> {
                    assertThat(lookup.hit()).isFalse();
                    assertThat(lookup.similarity()).isNull();
                })
                .verifyComplete();

        ChatRequest otherModel = request("gateway semantic cache saves model cost");
        otherModel.setModel("other-model");
        StepVerifier.create(cache.lookup(context(otherModel, "tenant-a")))
                .assertNext(lookup -> {
                    assertThat(lookup.hit()).isFalse();
                    assertThat(lookup.similarity()).isNull();
                })
                .verifyComplete();
    }

    @Test
    void lookupMissesWhenTopSimilarityIsBelowThreshold() {
        GatewayProperties properties = properties(true);
        DefaultSemanticCache cache = cache(properties);
        GatewayContext stored = context(request("gateway semantic cache saves model cost"), "tenant-a");
        stored.providerBackedResponse(true);

        StepVerifier.create(cache.store(stored, GatewayResponse.ok(Map.of("answer", "cached"))))
                .verifyComplete();

        StepVerifier.create(cache.lookup(context(request("weather forecast tomorrow rain"), "tenant-a")))
                .assertNext(lookup -> {
                    assertThat(lookup.hit()).isFalse();
                    assertThat(lookup.cached()).isNull();
                    assertThat(lookup.similarity()).isNotNull();
                    assertThat(lookup.similarity()).isLessThan(0.95f);
                })
                .verifyComplete();
    }

    private DefaultSemanticCache cache(GatewayProperties properties) {
        return new DefaultSemanticCache(
                properties,
                new CanonicalPromptRenderer(new ObjectMapper()),
                new LocalLexicalEmbeddingClient(),
                new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100),
                new SemanticCacheNamespace(),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private GatewayProperties properties(boolean enabled) {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.setEnabled(enabled);
        semantic.setThreshold(0.95);
        semantic.setOnlyWhenTemperatureBelow(0.3);
        semantic.setOnlyWhenTopPBelow(0.3);
        return properties;
    }

    private GatewayContext context(ChatRequest request, String tenant) {
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.apiKey(new com.llmgateway.auth.ApiKeyInfo("key", tenant, 10, 10));
        return context;
    }

    private ChatRequest request(String content) {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent(content);

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setTemperature(0.2);
        request.setTopP(0.2);
        request.setMessages(List.of(message));
        return request;
    }
}
