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

import static org.assertj.core.api.Assertions.assertThat;

class DefaultResilientCallerTest {

    @Test
    void marksProviderAttemptedAndActualUpstreamOnlyOnSuccessfulResponse() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 1);
        GatewayProperties.Provider primary = provider("deepseek", "success");
        properties.getProviders().add(primary);
        GatewayContext context = contextWithRoute(primary, List.of());
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.call(context))
                .expectNextMatches(response -> response.toString().contains("deepseek-ok"))
                .verifyComplete();

        assertThat(context.providerCallAttempted()).isTrue();
        assertThat(context.upstreamProvider()).contains("deepseek");
        assertThat(context.actualUpstreamProvider()).contains("deepseek");
    }

    @Test
    void marksAttemptedButNotActualUpstreamWhenProviderFails() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 1);
        GatewayProperties.Provider primary = provider("broken", "fail-400");
        properties.getProviders().add(primary);
        GatewayContext context = contextWithRoute(primary, List.of());
        DefaultResilientCaller caller = caller(properties);

        StepVerifier.create(caller.call(context))
                .expectErrorMatches(error -> error instanceof ProviderException providerException
                        && providerException.statusCode() == 400)
                .verify();

        assertThat(context.providerCallAttempted()).isTrue();
        assertThat(context.upstreamProvider()).contains("broken");
        assertThat(context.actualUpstreamProvider()).isEmpty();
    }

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
    void fallsBackWhenPrimaryReturns429() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 3);
        GatewayProperties.Provider limited = provider("limited", "fail-429");
        GatewayProperties.Provider backup = provider("backup", "success");
        backup.setMockResponse("rate-limit-fallback-ok");
        properties.getProviders().addAll(List.of(limited, backup));
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();

        GatewayContext context = contextWithRoute(limited, backup);
        DefaultResilientCaller caller = caller(properties, meterRegistry);

        StepVerifier.create(caller.call(context))
                .expectNextMatches(response -> response.toString().contains("rate-limit-fallback-ok")
                        && context.upstreamProvider().orElseThrow().equals("backup"))
                .verifyComplete();

        assertFallbackRecordedOnce(meterRegistry, "limited", "backup");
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

        assertThat(context.providerCallAttempted()).isTrue();
        assertThat(context.actualUpstreamProvider()).contains("backup");
        assertThat(context.providerBackedResponse()).isTrue();
    }

    @Test
    void streamFallsBackWhenPrimaryReturns429BeforeFirstChunk() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 3);
        GatewayProperties.Provider limited = provider("limited", "fail-429");
        GatewayProperties.Provider backup = provider("backup", "success");
        backup.setMockResponse("stream-rate-limit-fallback-ok");
        properties.getProviders().addAll(List.of(limited, backup));
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();

        GatewayContext context = contextWithRoute(limited, backup);
        DefaultResilientCaller caller = caller(properties, meterRegistry);

        StepVerifier.create(caller.callStream(context).map(event -> event.data()))
                .expectNextMatches(data -> data.contains("stream-rate-limit-fallback-ok")
                        && context.upstreamProvider().orElseThrow().equals("backup"))
                .expectNext("[DONE]")
                .verifyComplete();

        assertFallbackRecordedOnce(meterRegistry, "limited", "backup");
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

    @Test
    void retryAttemptsDoNotIndependentlyOpenCircuitBreaker() {
        GatewayProperties properties = properties(Duration.ofSeconds(1), 3);
        GatewayProperties.Provider broken = provider("broken", "fail-500");
        properties.getProviders().add(broken);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        DefaultResilientCaller caller = caller(properties, meterRegistry);

        StepVerifier.create(caller.call(contextWithRoute(broken, List.of())))
                .expectErrorMatches(error -> error instanceof ProviderException providerException
                        && providerException.statusCode() == 500)
                .verify();

        assertThat(meterRegistry.find("gateway.provider.retries")
                .tags("provider", "broken", "event", "RETRY")
                .counter()
                .count()).isEqualTo(2);
        assertCircuitBreakerState(meterRegistry, "broken", 0.0);

        StepVerifier.create(caller.call(contextWithRoute(broken, List.of())))
                .expectErrorMatches(error -> error instanceof ProviderException providerException
                        && providerException.statusCode() == 500)
                .verify();

        assertCircuitBreakerState(meterRegistry, "broken", 1.0);
    }

    private DefaultResilientCaller caller(GatewayProperties properties) {
        return caller(properties, new SimpleMeterRegistry());
    }

    private DefaultResilientCaller caller(GatewayProperties properties, SimpleMeterRegistry meterRegistry) {
        return new DefaultResilientCaller(
                properties,
                new ProviderRegistry(properties, List.of(new MockProvider())),
                new ProviderErrorClassifier(),
                meterRegistry);
    }

    private void assertFallbackRecordedOnce(SimpleMeterRegistry meterRegistry, String from, String to) {
        assertThat(meterRegistry.find("gateway.provider.fallbacks")
                .tags("from", from, "to", to, "model", "deepseek-chat")
                .counter()
                .count()).isEqualTo(1);
    }

    private void assertCircuitBreakerState(SimpleMeterRegistry meterRegistry, String provider, double expected) {
        assertThat(meterRegistry.find("gateway.circuitbreaker.state")
                .tag("provider", provider)
                .gauge()
                .value()).isEqualTo(expected);
    }

    private GatewayContext contextWithRoute(
            GatewayProperties.Provider primary,
            GatewayProperties.Provider fallback) {
        return contextWithRoute(primary, List.of(fallback));
    }

    private GatewayContext contextWithRoute(
            GatewayProperties.Provider primary,
            List<GatewayProperties.Provider> fallbacks) {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.routingDecision(new RoutingDecision(primary, fallbacks, "model-alias"));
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
