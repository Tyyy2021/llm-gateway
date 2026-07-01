package com.llmgateway.resilience;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.provider.MockProvider;
import com.llmgateway.provider.ProviderException;
import com.llmgateway.provider.ProviderRegistry;
import com.llmgateway.router.RoutingDecision;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import reactor.test.StepVerifier;

class DefaultResilientCallerTest {

    @Test
    void fallsBackWhenPrimaryReturns5xx() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 1);
        GatewayProperties.Provider broken = provider("broken", "fail-500");
        GatewayProperties.Provider backup = provider("backup", "success");
        backup.setMockResponse("fallback-ok");
        properties.getProviders().addAll(List.of(broken, backup));

        GatewayContext context = contextWithRoute(broken, backup);
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.call(context))
                .expectNextMatches(response -> response.toString().contains("fallback-ok")
                        && context.upstreamProvider().orElseThrow().equals("backup"))
                .verifyComplete();
    }

    @Test
    void doesNotFallbackWhenPrimaryReturns4xx() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 1);
        GatewayProperties.Provider broken = provider("broken", "fail-400");
        GatewayProperties.Provider backup = provider("backup", "success");
        properties.getProviders().addAll(List.of(broken, backup));

        GatewayContext context = contextWithRoute(broken, backup);
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.call(context))
                .expectErrorMatches(error -> error instanceof ProviderException providerException
                        && providerException.statusCode() == 400
                        && context.upstreamProvider().orElseThrow().equals("broken"))
                .verify();
    }

    @Test
    void fallsBackWhenPrimaryTimesOut() {
        GatewayProperties properties = properties(Duration.ofMillis(50), 1);
        GatewayProperties.Provider slow = provider("slow", "timeout");
        slow.setMockDelay(Duration.ofMillis(250));
        GatewayProperties.Provider backup = provider("backup", "success");
        backup.setMockResponse("timeout-fallback-ok");
        properties.getProviders().addAll(List.of(slow, backup));

        GatewayContext context = contextWithRoute(slow, backup);
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.call(context))
                .expectNextMatches(response -> response.toString().contains("timeout-fallback-ok")
                        && context.upstreamProvider().orElseThrow().equals("backup"))
                .verifyComplete();
    }

    @Test
    void streamFallsBackWhenPrimaryFailsBeforeFirstChunk() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 1);
        GatewayProperties.Provider broken = provider("broken", "fail-500");
        GatewayProperties.Provider backup = provider("backup", "success");
        backup.setMockResponse("stream-fallback-ok");
        properties.getProviders().addAll(List.of(broken, backup));

        GatewayContext context = contextWithRoute(broken, backup);
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.callStream(context).map(event -> event.data()))
                .expectNextMatches(data -> data.contains("stream-fallback-ok")
                        && context.upstreamProvider().orElseThrow().equals("backup"))
                .expectNext("[DONE]")
                .verifyComplete();
    }

    @Test
    void streamDoesNotFallbackAfterFirstChunkWasEmitted() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 1);
        GatewayProperties.Provider unstable = provider("unstable", "stream-fail-after-first");
        GatewayProperties.Provider backup = provider("backup", "success");
        backup.setMockResponse("must-not-appear");
        properties.getProviders().addAll(List.of(unstable, backup));

        GatewayContext context = contextWithRoute(unstable, backup);
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.callStream(context).map(event -> event.data()))
                .expectNextMatches(data -> data.contains("first-chunk")
                        && context.upstreamProvider().orElseThrow().equals("unstable"))
                .expectErrorMatches(error -> error instanceof ProviderException providerException
                        && providerException.statusCode() == 500)
                .verify();
    }

    private DefaultResilientCaller caller(GatewayProperties properties) {
        return new DefaultResilientCaller(
                properties,
                new ProviderRegistry(properties, List.of(new MockProvider())),
                new ProviderErrorClassifier(),
                new SimpleMeterRegistry());
    }

    private GatewayContext contextWithRoute(
            GatewayProperties.Provider primary,
            GatewayProperties.Provider fallback) {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.routingDecision(new RoutingDecision(primary, List.of(fallback), "model-alias"));
        return context;
    }

    private GatewayProperties properties(Duration timeout, int maxAttempts) {
        GatewayProperties properties = new GatewayProperties();
        properties.getProviders().clear();
        properties.getResilience().setTimeout(timeout);
        properties.getResilience().getRetry().setMaxAttempts(maxAttempts);
        properties.getResilience().getRetry().setBackoff(Duration.ZERO);
        properties.getResilience().getCircuitBreaker().setMinimumNumberOfCalls(2);
        return properties;
    }

    private GatewayProperties.Provider provider(String name, String behavior) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(name);
        provider.setType("mock");
        provider.setBaseUrl("http://mock.local");
        provider.setModels(List.of("deepseek-chat"));
        provider.setMockBehavior(behavior);
        provider.setMockResponse(name + "-ok");
        return provider;
    }
}
