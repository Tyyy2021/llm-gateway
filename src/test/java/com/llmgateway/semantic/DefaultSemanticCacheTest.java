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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import reactor.core.publisher.Mono;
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
        populate(cache, stored, Map.of("answer", "cached"));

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
        populate(cache, stored, Map.of("answer", "cached"));

        StepVerifier.create(cache.lookup(context(request("weather forecast tomorrow rain"), "tenant-a")))
                .assertNext(lookup -> {
                    assertThat(lookup.hit()).isFalse();
                    assertThat(lookup.cached()).isNull();
                    assertThat(lookup.similarity()).isNotNull();
                    assertThat(lookup.similarity()).isLessThan(0.95f);
                })
                .verifyComplete();
    }

    @Test
    void semanticMissReusesLookupEmbeddingAndRenderingForStore() {
        CountingPromptRenderer renderer = new CountingPromptRenderer();
        CountingEmbeddingClient embeddings = new CountingEmbeddingClient();
        DefaultSemanticCache cache = cache(
                properties(true),
                renderer,
                embeddings,
                new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100));
        GatewayContext context = context(request("semantic cache"), "tenant-a");

        StepVerifier.create(cache.lookup(context))
                .assertNext(lookup -> assertThat(lookup.hit()).isFalse())
                .verifyComplete();

        context.providerBackedResponse(true);
        StepVerifier.create(cache.store(context, GatewayResponse.ok(Map.of("answer", "provider"))))
                .verifyComplete();

        assertThat(embeddings.calls).hasValue(1);
        assertThat(renderer.calls).hasValue(1);
        assertThat(context.semanticCacheProbe()).isPresent();
    }

    @Test
    void missingProbeSkipsStoreWithoutEmbeddingOrRendering() {
        CountingPromptRenderer renderer = new CountingPromptRenderer();
        CountingEmbeddingClient embeddings = new CountingEmbeddingClient();
        RecordingVectorStore vectorStore = new RecordingVectorStore();
        DefaultSemanticCache cache = cache(properties(true), renderer, embeddings, vectorStore);
        GatewayContext context = context(request("semantic cache"), "tenant-a");
        context.providerBackedResponse(true);

        StepVerifier.create(cache.store(context, GatewayResponse.ok(Map.of("answer", "provider"))))
                .verifyComplete();

        assertThat(embeddings.calls).hasValue(0);
        assertThat(renderer.calls).hasValue(0);
        assertThat(vectorStore.upserts).hasValue(0);
    }

    @Test
    void incompatibleProbeMetadataSkipsStoreWithoutEmbeddingOrRendering() {
        GatewayProperties properties = properties(true);
        CountingPromptRenderer renderer = new CountingPromptRenderer();
        CountingEmbeddingClient embeddings = new CountingEmbeddingClient();
        RecordingVectorStore vectorStore = new RecordingVectorStore();
        DefaultSemanticCache cache = cache(properties, renderer, embeddings, vectorStore);
        GatewayContext context = context(request("semantic cache"), "tenant-a");
        SemanticCacheNamespace namespace = new SemanticCacheNamespace();
        RenderedPrompt rendered = new CanonicalPromptRenderer(new ObjectMapper())
                .render(context.request());
        EmbeddingResult embedding = new EmbeddingResult(
                new float[] {1.0f},
                "test-provider",
                "test-model",
                1,
                null);
        String expectedNamespace = namespace.namespace(context);
        String expectedNamespaceHash = namespace.namespaceHash(context);
        String expectedSpace = properties.getCache().getSemantic().getEmbedding().getSpaceId();
        context.providerBackedResponse(true);

        List<SemanticCacheProbe> incompatibleProbes = List.of(
                new SemanticCacheProbe(
                        rendered,
                        "other-tenant:deepseek-chat",
                        expectedNamespaceHash,
                        expectedSpace,
                        embedding),
                new SemanticCacheProbe(
                        rendered,
                        expectedNamespace,
                        "wrong-namespace-hash",
                        expectedSpace,
                        embedding),
                new SemanticCacheProbe(
                        new RenderedPrompt("chat-v0", rendered.text(), rendered.hash()),
                        expectedNamespace,
                        expectedNamespaceHash,
                        expectedSpace,
                        embedding),
                new SemanticCacheProbe(
                        rendered,
                        expectedNamespace,
                        expectedNamespaceHash,
                        "other-space",
                        embedding));

        for (SemanticCacheProbe probe : incompatibleProbes) {
            context.semanticCacheProbe(probe);
            StepVerifier.create(cache.store(
                            context,
                            GatewayResponse.ok(Map.of("answer", "provider"))))
                    .verifyComplete();
        }

        assertThat(embeddings.calls).hasValue(0);
        assertThat(renderer.calls).hasValue(0);
        assertThat(vectorStore.upserts).hasValue(0);
    }

    @Test
    void requestedModelChangeMakesLookupProbeIncompatibleForStore() {
        CountingPromptRenderer renderer = new CountingPromptRenderer();
        CountingEmbeddingClient embeddings = new CountingEmbeddingClient();
        RecordingVectorStore vectorStore = new RecordingVectorStore();
        DefaultSemanticCache cache = cache(properties(true), renderer, embeddings, vectorStore);
        GatewayContext context = context(request("semantic cache"), "tenant-a");

        StepVerifier.create(cache.lookup(context))
                .assertNext(lookup -> assertThat(lookup.hit()).isFalse())
                .verifyComplete();

        context.request().setModel("other-model");
        context.providerBackedResponse(true);
        StepVerifier.create(cache.store(context, GatewayResponse.ok(Map.of("answer", "provider"))))
                .verifyComplete();

        assertThat(embeddings.calls).hasValue(1);
        assertThat(renderer.calls).hasValue(1);
        assertThat(vectorStore.upserts).hasValue(0);
    }

    @Test
    void vectorSearchErrorClearsProbe() {
        VectorStore failingStore = new VectorStore() {
            @Override
            public Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query) {
                return Mono.error(new IllegalStateException("vector unavailable"));
            }

            @Override
            public Mono<Void> upsert(SemanticCacheEntry entry) {
                return Mono.empty();
            }
        };
        GatewayContext context = context(request("semantic cache"), "tenant-a");
        DefaultSemanticCache cache = cache(
                properties(true),
                new CanonicalPromptRenderer(new ObjectMapper()),
                new LocalLexicalEmbeddingClient(256),
                failingStore);

        StepVerifier.create(cache.lookup(context))
                .expectErrorMessage("vector unavailable")
                .verify();

        assertThat(context.semanticCacheProbe()).isEmpty();
    }

    private DefaultSemanticCache cache(GatewayProperties properties) {
        return cache(properties, new LocalLexicalEmbeddingClient(256));
    }

    private DefaultSemanticCache cache(
            GatewayProperties properties,
            EmbeddingClient embeddingClient) {
        return cache(
                properties,
                new CanonicalPromptRenderer(new ObjectMapper()),
                embeddingClient,
                new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100));
    }

    private DefaultSemanticCache cache(
            GatewayProperties properties,
            CanonicalPromptRenderer renderer,
            EmbeddingClient embeddingClient,
            VectorStore vectorStore) {
        return new DefaultSemanticCache(
                properties,
                renderer,
                embeddingClient,
                vectorStore,
                new SemanticCacheNamespace(),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private void populate(
            DefaultSemanticCache cache,
            GatewayContext context,
            Object responseBody) {
        SemanticCacheLookup lookup = cache.lookup(context).block();
        assertThat(lookup).isNotNull();
        assertThat(lookup.hit()).isFalse();
        context.providerBackedResponse(true);
        cache.store(context, GatewayResponse.ok(responseBody)).block();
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

    private static final class CountingEmbeddingClient implements EmbeddingClient {
        private final AtomicInteger calls = new AtomicInteger();
        private final LocalLexicalEmbeddingClient delegate = new LocalLexicalEmbeddingClient(256);

        @Override
        public Mono<EmbeddingResult> embed(String model, String input) {
            calls.incrementAndGet();
            return delegate.embed(model, input);
        }
    }

    private static final class CountingPromptRenderer extends CanonicalPromptRenderer {
        private final AtomicInteger calls = new AtomicInteger();

        private CountingPromptRenderer() {
            super(new ObjectMapper());
        }

        @Override
        public RenderedPrompt render(ChatRequest request) {
            calls.incrementAndGet();
            return super.render(request);
        }
    }

    private static final class RecordingVectorStore implements VectorStore {
        private final AtomicInteger upserts = new AtomicInteger();

        @Override
        public Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query) {
            return Mono.just(List.of());
        }

        @Override
        public Mono<Void> upsert(SemanticCacheEntry entry) {
            upserts.incrementAndGet();
            return Mono.empty();
        }
    }
}
