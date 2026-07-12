package com.llmgateway.pipeline.stage;

import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.cache.CacheLookup;
import com.llmgateway.cache.ExactCache;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.semantic.SemanticBypassReason;
import com.llmgateway.semantic.SemanticCache;
import com.llmgateway.semantic.SemanticCacheLookup;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Offset.offset;

class SemanticCacheStageTest {

    @Test
    void semanticHitReturnsCachedResponseWithoutProviderCall() {
        TestSemanticCache semanticCache = TestSemanticCache.hit(Map.of("answer", "cached"));
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "cached")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_HIT");
        assertThat(context.semanticCacheStatus()).contains("HIT");
        assertThat(context.providerBackedResponse()).isFalse();
        assertThat(providerCalls).hasValue(0);
        assertThat(semanticCache.lookupCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(0);
    }

    @Test
    void semanticMissCallsProviderAndStoresProviderBackedResponse() {
        TestSemanticCache semanticCache = TestSemanticCache.miss();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_MISS");
        assertThat(context.semanticCacheStatus()).contains("MISS");
        assertThat(context.providerBackedResponse()).isTrue();
        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(1);
    }

    @Test
    void recordsSemanticLookupAndStoreResultsOnMissAndStoreSuccess() {
        TestSemanticCache semanticCache = TestSemanticCache.miss();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.semanticLookupResult()).contains("MISS");
        assertThat(context.semanticStoreResult()).contains("SUCCESS");
    }

    @Test
    void lookupErrorFailOpensWithoutSemanticStore() {
        TestSemanticCache semanticCache = TestSemanticCache.lookupError();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        GatewayResponse response = stage.handle(context, providerChain(providerCalls)).block();

        assertThat(response).isNotNull();
        assertThat(response.status()).isEqualTo(HttpStatus.OK);
        assertThat(response.body()).isEqualTo(Map.of("answer", "provider"));
        assertThat(context.semanticLookupResult()).contains("ERROR");
        assertThat(context.semanticBypassReason()).contains("LOOKUP_ERROR");
        assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_BYPASS");
        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(0);
    }

    @Test
    void providerErrorAfterSemanticMissDoesNotStore() {
        TestSemanticCache semanticCache = TestSemanticCache.miss();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, ignored -> {
                    providerCalls.incrementAndGet();
                    return Mono.error(new IllegalStateException("provider failed"));
                }))
                .expectErrorMessage("provider failed")
                .verify();

        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(0);
        assertThat(context.semanticStoreResult()).contains("SKIPPED");
    }

    @Test
    void recordsSemanticLookupErrorAsBypassResult() {
        TestSemanticCache semanticCache = TestSemanticCache.lookupError();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.semanticLookupResult()).contains("ERROR");
        assertThat(context.semanticStoreResult()).contains("SKIPPED");
    }

    @Test
    void storeErrorStillReturnsProviderResponse() {
        TestSemanticCache semanticCache = TestSemanticCache.storeError();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        GatewayResponse response = stage.handle(context, providerChain(providerCalls)).block();

        assertThat(response).isNotNull();
        assertThat(response.status()).isEqualTo(HttpStatus.OK);
        assertThat(response.body()).isEqualTo(Map.of("answer", "provider"));
        assertThat(context.semanticStoreResult()).contains("FAILED");
        assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_MISS");
        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(1);
    }

    @Test
    void synchronousLookupFailureFailsOpenToProvider() {
        SynchronousThrowingSemanticCache semanticCache =
                new SynchronousThrowingSemanticCache(true);
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body())
                        .isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(0);
        assertThat(context.semanticLookupResult()).contains("ERROR");
        assertThat(context.semanticBypassReason()).contains("LOOKUP_ERROR");
    }

    @Test
    void synchronousStoreFailureKeepsProviderResponse() {
        SynchronousThrowingSemanticCache semanticCache =
                new SynchronousThrowingSemanticCache(false);
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body())
                        .isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(1);
        assertThat(semanticCache.storeCalls).hasValue(1);
        assertThat(context.semanticStoreResult()).contains("FAILED");
    }

    @Test
    void recordsSemanticStoreFailureWithoutChangingMissDecision() {
        TestSemanticCache semanticCache = TestSemanticCache.storeError();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_MISS");
        assertThat(context.semanticLookupResult()).contains("MISS");
        assertThat(context.semanticStoreResult()).contains("FAILED");
    }

    @Test
    void recordsSemanticLookupAndStoreDurationMetrics() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        TestSemanticCache semanticCache = TestSemanticCache.miss();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache, meterRegistry);
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(new AtomicInteger())))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(meterRegistry.find("gateway.semantic.cache.lookup.duration")
                .tags("model", "deepseek-chat", "result", "miss")
                .timer()
                .count()).isEqualTo(1);
        assertThat(meterRegistry.find("gateway.semantic.cache.store.duration")
                .tags("model", "deepseek-chat", "result", "success")
                .timer()
                .count()).isEqualTo(1);
    }

    @Test
    void recordsSimilarityForHitsAndBelowThresholdMisses() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        SemanticCacheStage hitStage = new SemanticCacheStage(
                TestSemanticCache.hit(Map.of("answer", "cached"), 0.99f),
                meterRegistry);
        SemanticCacheStage missStage = new SemanticCacheStage(
                TestSemanticCache.miss(0.72f),
                meterRegistry);

        StepVerifier.create(hitStage.handle(context(), providerChain(new AtomicInteger())))
                .expectNextCount(1)
                .verifyComplete();
        StepVerifier.create(missStage.handle(context(), providerChain(new AtomicInteger())))
                .expectNextCount(1)
                .verifyComplete();

        var hitSummary = meterRegistry.find("gateway.semantic.cache.similarity")
                .tags("model", "deepseek-chat", "result", "hit")
                .summary();
        var missSummary = meterRegistry.find("gateway.semantic.cache.similarity")
                .tags("model", "deepseek-chat", "result", "miss")
                .summary();

        assertThat(hitSummary).isNotNull();
        assertThat(missSummary).isNotNull();
        assertThat(hitSummary.totalAmount()).isCloseTo(0.99, offset(0.0001));
        assertThat(missSummary.totalAmount()).isCloseTo(0.72, offset(0.0001));
    }

    @Test
    void recordsSemanticErrorAndBypassDurationMetrics() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        TestSemanticCache lookupError = TestSemanticCache.lookupError();
        SemanticCacheStage lookupErrorStage = new SemanticCacheStage(lookupError, meterRegistry);

        StepVerifier.create(lookupErrorStage.handle(context(), providerChain(new AtomicInteger())))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        TestSemanticCache bypass = TestSemanticCache.bypass(SemanticBypassReason.HIGH_TEMPERATURE);
        SemanticCacheStage bypassStage = new SemanticCacheStage(bypass, meterRegistry);

        StepVerifier.create(bypassStage.handle(context(), providerChain(new AtomicInteger())))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(meterRegistry.find("gateway.semantic.cache.lookup.duration")
                .tags("model", "deepseek-chat", "result", "error")
                .timer()
                .count()).isEqualTo(1);
        assertThat(meterRegistry.find("gateway.semantic.cache.lookup.duration")
                .tags("model", "deepseek-chat", "result", "bypass")
                .timer()
                .count()).isEqualTo(1);
    }

    @Test
    void cacheOffBypassesSemanticLookupAndStore() {
        TestSemanticCache semanticCache = TestSemanticCache.hit(Map.of("answer", "cached"));
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        HttpHeaders headers = new HttpHeaders();
        headers.set("x-gateway-cache", "off");
        GatewayContext context = GatewayContext.create(request(), headers);

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("BYPASS");
        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(0);
        assertThat(semanticCache.storeCalls).hasValue(0);
    }

    @Test
    void disabledSemanticCacheDoesNotOverwriteExistingMissStatus() {
        TestSemanticCache semanticCache = TestSemanticCache.disabled();
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();
        context.cacheStatus("MISS");

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("MISS");
        assertThat(context.semanticCacheStatus()).isEmpty();
        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(0);
        assertThat(semanticCache.storeCalls).hasValue(0);
    }

    @Test
    void semanticBypassCallsProviderWithoutStore() {
        TestSemanticCache semanticCache = TestSemanticCache.bypass(SemanticBypassReason.HIGH_TEMPERATURE);
        SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_BYPASS");
        assertThat(context.semanticCacheStatus()).contains("BYPASS");
        assertThat(context.semanticBypassReason()).contains(SemanticBypassReason.HIGH_TEMPERATURE.name());
        assertThat(providerCalls).hasValue(1);
        assertThat(semanticCache.lookupCalls).hasValue(0);
        assertThat(semanticCache.storeCalls).hasValue(0);
    }

    @Test
    void exactHitDoesNotCallSemanticCacheOrProvider() {
        TestExactCache exactCache = TestExactCache.hit(Map.of("answer", "exact"));
        TestSemanticCache semanticCache = TestSemanticCache.hit(Map.of("answer", "semantic"));
        ExactCacheStage exactStage = new ExactCacheStage(exactCache);
        SemanticCacheStage semanticStage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        GatewayContext context = context();

        StepVerifier.create(exactStage.handle(
                        context,
                        nextContext -> semanticStage.handle(nextContext, providerChain(providerCalls))))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "exact")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("HIT");
        assertThat(exactCache.lookupCalls).hasValue(1);
        assertThat(exactCache.storeCalls).hasValue(0);
        assertThat(semanticCache.lookupCalls).hasValue(0);
        assertThat(semanticCache.storeCalls).hasValue(0);
        assertThat(providerCalls).hasValue(0);
    }

    @Test
    void semanticHitDoesNotWriteThroughExactCache() {
        TestExactCache exactCache = TestExactCache.miss();
        TestSemanticCache semanticCache = TestSemanticCache.hit(Map.of("answer", "semantic"));
        ExactCacheStage exactStage = new ExactCacheStage(exactCache);
        SemanticCacheStage semanticStage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();

        StepVerifier.create(exactStage.handle(
                        context(),
                        nextContext -> semanticStage.handle(nextContext, providerChain(providerCalls))))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "semantic")))
                .verifyComplete();

        StepVerifier.create(exactStage.handle(
                        context(),
                        nextContext -> semanticStage.handle(nextContext, providerChain(providerCalls))))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "semantic")))
                .verifyComplete();

        assertThat(exactCache.lookupCalls).hasValue(2);
        assertThat(exactCache.storeCalls).hasValue(0);
        assertThat(semanticCache.lookupCalls).hasValue(2);
        assertThat(semanticCache.storeCalls).hasValue(0);
        assertThat(providerCalls).hasValue(0);
    }

    @Test
    void cacheOffBypassesExactAndSemanticLookupAndStore() {
        TestExactCache exactCache = TestExactCache.hit(Map.of("answer", "exact"));
        TestSemanticCache semanticCache = TestSemanticCache.hit(Map.of("answer", "semantic"));
        ExactCacheStage exactStage = new ExactCacheStage(exactCache);
        SemanticCacheStage semanticStage = new SemanticCacheStage(semanticCache);
        AtomicInteger providerCalls = new AtomicInteger();
        HttpHeaders headers = new HttpHeaders();
        headers.set("x-gateway-cache", "off");
        GatewayContext context = GatewayContext.create(request(), headers);

        StepVerifier.create(exactStage.handle(
                        context,
                        nextContext -> semanticStage.handle(nextContext, providerChain(providerCalls))))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
                .verifyComplete();

        assertThat(context.cacheStatus()).isEqualTo("BYPASS");
        assertThat(exactCache.lookupCalls).hasValue(0);
        assertThat(exactCache.storeCalls).hasValue(0);
        assertThat(semanticCache.lookupCalls).hasValue(0);
        assertThat(semanticCache.storeCalls).hasValue(0);
        assertThat(providerCalls).hasValue(1);
    }

    private GatewayContext context() {
        GatewayContext context = GatewayContext.create(request(), HttpHeaders.EMPTY);
        context.cacheStatus("MISS");
        return context;
    }

    private GatewayChain providerChain(AtomicInteger providerCalls) {
        return context -> {
            providerCalls.incrementAndGet();
            context.providerBackedResponse(true);
            return Mono.just(GatewayResponse.ok(Map.of("answer", "provider")));
        };
    }

    private ChatRequest request() {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("hello");
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setMessages(List.of(message));
        request.setTemperature(0.2);
        return request;
    }

    private static final class TestSemanticCache implements SemanticCache {
        private final boolean cacheable;
        private final SemanticBypassReason bypassReason;
        private final Mono<SemanticCacheLookup> lookup;
        private final boolean storeError;
        private final AtomicInteger lookupCalls = new AtomicInteger();
        private final AtomicInteger storeCalls = new AtomicInteger();

        private TestSemanticCache(
                boolean cacheable,
                SemanticBypassReason bypassReason,
                Mono<SemanticCacheLookup> lookup,
                boolean storeError) {
            this.cacheable = cacheable;
            this.bypassReason = bypassReason;
            this.lookup = lookup;
            this.storeError = storeError;
        }

        static TestSemanticCache hit(Object cached) {
            return hit(cached, 1.0f);
        }

        static TestSemanticCache hit(Object cached, float similarity) {
            return new TestSemanticCache(
                    true,
                    null,
                    Mono.just(SemanticCacheLookup.hit(cached, similarity)),
                    false);
        }

        static TestSemanticCache miss() {
            return new TestSemanticCache(true, null, Mono.just(SemanticCacheLookup.miss()), false);
        }

        static TestSemanticCache miss(float similarity) {
            return new TestSemanticCache(
                    true,
                    null,
                    Mono.just(SemanticCacheLookup.miss(similarity)),
                    false);
        }

        static TestSemanticCache lookupError() {
            return new TestSemanticCache(true, null, Mono.error(new IllegalStateException("lookup failed")), false);
        }

        static TestSemanticCache storeError() {
            return new TestSemanticCache(true, null, Mono.just(SemanticCacheLookup.miss()), true);
        }

        static TestSemanticCache disabled() {
            return new TestSemanticCache(false, SemanticBypassReason.DISABLED, Mono.just(SemanticCacheLookup.miss()), false);
        }

        static TestSemanticCache bypass(SemanticBypassReason reason) {
            return new TestSemanticCache(false, reason, Mono.just(SemanticCacheLookup.miss()), false);
        }

        @Override
        public boolean isCacheable(GatewayContext context) {
            if (!cacheable && bypassReason != null) {
                context.semanticBypassReason(bypassReason.name());
            }
            return cacheable;
        }

        @Override
        public Mono<SemanticCacheLookup> lookup(GatewayContext context) {
            lookupCalls.incrementAndGet();
            return lookup;
        }

        @Override
        public Mono<Void> store(GatewayContext context, GatewayResponse response) {
            storeCalls.incrementAndGet();
            if (storeError) {
                return Mono.error(new IllegalStateException("store failed"));
            }
            return Mono.empty();
        }
    }

    private static final class SynchronousThrowingSemanticCache implements SemanticCache {
        private final boolean throwOnLookup;
        private final AtomicInteger lookupCalls = new AtomicInteger();
        private final AtomicInteger storeCalls = new AtomicInteger();

        private SynchronousThrowingSemanticCache(boolean throwOnLookup) {
            this.throwOnLookup = throwOnLookup;
        }

        @Override
        public boolean isCacheable(GatewayContext context) {
            return true;
        }

        @Override
        public Mono<SemanticCacheLookup> lookup(GatewayContext context) {
            lookupCalls.incrementAndGet();
            if (throwOnLookup) {
                throw new IllegalStateException("synchronous lookup failure");
            }
            return Mono.just(SemanticCacheLookup.miss());
        }

        @Override
        public Mono<Void> store(GatewayContext context, GatewayResponse response) {
            storeCalls.incrementAndGet();
            throw new IllegalStateException("synchronous store failure");
        }
    }

    private static final class TestExactCache implements ExactCache {
        private static final String KEY = "cache:exact:test";

        private final Object hitBody;
        private final AtomicInteger lookupCalls = new AtomicInteger();
        private final AtomicInteger storeCalls = new AtomicInteger();

        private TestExactCache(Object hitBody) {
            this.hitBody = hitBody;
        }

        static TestExactCache hit(Object body) {
            return new TestExactCache(body);
        }

        static TestExactCache miss() {
            return new TestExactCache(null);
        }

        @Override
        public boolean isCacheable(ChatRequest request) {
            return true;
        }

        @Override
        public String keyOf(ChatRequest request) {
            return KEY;
        }

        @Override
        public Mono<CacheLookup> lookup(ChatRequest request) {
            lookupCalls.incrementAndGet();
            if (hitBody != null) {
                return Mono.just(CacheLookup.hit(KEY, hitBody));
            }
            return Mono.just(CacheLookup.miss(KEY));
        }

        @Override
        public Mono<Void> store(String key, Object response) {
            storeCalls.incrementAndGet();
            return Mono.empty();
        }
    }
}
