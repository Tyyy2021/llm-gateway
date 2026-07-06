package com.llmgateway.pipeline.stage;

import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.cache.CacheLookup;
import com.llmgateway.cache.ExactCache;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class ExactCacheStageTest {

    @Test
    void concurrentMissesForSameKeyShareOneUpstreamCallAndStoreOnce() {
        TestExactCache exactCache = new TestExactCache();
        ExactCacheStage stage = new ExactCacheStage(exactCache);
        Sinks.One<GatewayResponse> upstream = Sinks.one();
        AtomicInteger upstreamCalls = new AtomicInteger();
        GatewayResponse response = GatewayResponse.ok(Map.of("content", "single-flight"));
        GatewayChain chain = context -> Mono.defer(() -> {
            upstreamCalls.incrementAndGet();
            return upstream.asMono()
                    .doOnNext(ignored -> context.providerBackedResponse(true));
        });
        GatewayContext owner = context();
        GatewayContext waiter = context();

        Flux<GatewayResponse> responses = Flux.merge(
                stage.handle(owner, chain),
                stage.handle(waiter, chain));

        StepVerifier.create(responses)
                .then(() -> {
                    assertThat(upstreamCalls).hasValue(1);
                    upstream.tryEmitValue(response);
                })
                .expectNext(response)
                .expectNext(response)
                .verifyComplete();

        assertThat(exactCache.storeCalls).hasValue(1);
        assertThat(owner.cacheStatus()).isEqualTo("MISS");
        assertThat(waiter.cacheStatus()).isEqualTo("COALESCED");
    }

    @Test
    void upstreamFailureClearsInFlightEntryForNextAttempt() {
        TestExactCache exactCache = new TestExactCache();
        ExactCacheStage stage = new ExactCacheStage(exactCache);
        AtomicInteger upstreamCalls = new AtomicInteger();
        GatewayChain chain = context -> Mono.defer(() -> {
            int attempt = upstreamCalls.incrementAndGet();
            if (attempt == 1) {
                return Mono.error(new IllegalStateException("upstream failed"));
            }
            context.providerBackedResponse(true);
            return Mono.just(GatewayResponse.ok(Map.of("attempt", attempt)));
        });

        StepVerifier.create(stage.handle(context(), chain))
                .expectErrorMessage("upstream failed")
                .verify();

        StepVerifier.create(stage.handle(context(), chain))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("attempt", 2)))
                .verifyComplete();

        assertThat(upstreamCalls).hasValue(2);
        assertThat(exactCache.storeCalls).hasValue(1);
    }

    @Test
    void storesOnlyProviderBackedSuccessfulResponses() {
        TestExactCache exactCache = new TestExactCache();
        ExactCacheStage stage = new ExactCacheStage(exactCache);
        GatewayChain chain = context -> {
            context.providerBackedResponse(true);
            return Mono.just(GatewayResponse.ok(Map.of("content", "provider")));
        };

        StepVerifier.create(stage.handle(context(), chain))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("content", "provider")))
                .verifyComplete();

        assertThat(exactCache.storeCalls).hasValue(1);
    }

    @Test
    void doesNotStoreSyntheticSuccessfulResponses() {
        TestExactCache exactCache = new TestExactCache();
        ExactCacheStage stage = new ExactCacheStage(exactCache);
        GatewayChain chain = context -> Mono.just(GatewayResponse.ok(Map.of("content", "semantic-hit")));

        StepVerifier.create(stage.handle(context(), chain))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("content", "semantic-hit")))
                .verifyComplete();

        assertThat(exactCache.storeCalls).hasValue(0);
    }

    private GatewayContext context() {
        return GatewayContext.create(request(), HttpHeaders.EMPTY);
    }

    private ChatRequest request() {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("same prompt");

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setMessages(List.of(message));
        request.setTemperature(0.2);
        return request;
    }

    private static final class TestExactCache implements ExactCache {
        private static final String KEY = "cache:exact:test";

        private final AtomicInteger storeCalls = new AtomicInteger();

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
            return Mono.just(CacheLookup.miss(KEY));
        }

        @Override
        public Mono<Void> store(String key, Object response) {
            storeCalls.incrementAndGet();
            return Mono.empty();
        }
    }
}
