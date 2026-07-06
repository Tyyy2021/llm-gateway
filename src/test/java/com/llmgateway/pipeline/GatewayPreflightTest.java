package com.llmgateway.pipeline;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.auth.BearerTokenExtractor;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.stage.GatewayPreflightStage;
import com.llmgateway.ratelimit.RateLimitResult;
import com.llmgateway.router.RoutingDecision;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayPreflightTest {

    @Test
    void bearerExtractionErrorIsReactiveErrorSignal() {
        GatewayPreflight preflight = preflight(
                properties(),
                token -> Mono.just(apiKey()),
                (bucketKey, rate, burst, permits) -> Mono.just(new RateLimitResult(true, 0, 9)),
                request -> Mono.just(decision()));
        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.AUTHORIZATION, "Basic abc");
        GatewayContext context = GatewayContext.create(request(), headers);

        StepVerifier.create(preflight.prepare(context))
                .expectErrorMatches(error -> error instanceof GatewayException gatewayException
                        && gatewayException.status().value() == 401
                        && gatewayException.type().equals("invalid_api_key"))
                .verify();
    }

    @Test
    void prepareAuthenticatesRateLimitsAndRoutes() {
        AtomicReference<String> acquiredBucket = new AtomicReference<>();
        AtomicBoolean routed = new AtomicBoolean(false);
        RoutingDecision expectedDecision = decision();
        GatewayPreflight preflight = preflight(
                properties(),
                token -> Mono.just(apiKey()),
                (bucketKey, rate, burst, permits) -> {
                    acquiredBucket.set(bucketKey);
                    return Mono.just(new RateLimitResult(true, 0, 9));
                },
                request -> {
                    routed.set(true);
                    return Mono.just(expectedDecision);
                });
        GatewayContext context = GatewayContext.create(request(), bearerHeaders());

        StepVerifier.create(preflight.prepare(context))
                .expectNext(context)
                .verifyComplete();

        assertThat(context.apiKey()).hasValue(apiKey());
        assertThat(context.routingDecision()).hasValue(expectedDecision);
        assertThat(acquiredBucket).hasValue("bucket:{dev-key}:requests");
        assertThat(routed).isTrue();
    }

    @Test
    void rateLimitRejectionStopsBeforeRouting() {
        AtomicBoolean routed = new AtomicBoolean(false);
        GatewayPreflight preflight = preflight(
                properties(),
                token -> Mono.just(apiKey()),
                (bucketKey, rate, burst, permits) -> Mono.just(new RateLimitResult(false, 250, 0)),
                request -> {
                    routed.set(true);
                    return Mono.just(decision());
                });
        GatewayContext context = GatewayContext.create(request(), bearerHeaders());

        StepVerifier.create(preflight.prepare(context))
                .expectErrorMatches(error -> error instanceof GatewayException gatewayException
                        && gatewayException.status().value() == 429
                        && gatewayException.type().equals("rate_limit_exceeded")
                        && gatewayException.retryAfterMillis().orElseThrow() == 250)
                .verify();

        assertThat(routed).isFalse();
        assertThat(context.routingDecision()).isEmpty();
    }

    @Test
    void failOpenContinuesWhenRateLimiterFails() {
        GatewayProperties properties = properties();
        properties.getRateLimit().setFailOpen(true);
        RoutingDecision expectedDecision = decision();
        GatewayPreflight preflight = preflight(
                properties,
                token -> Mono.just(apiKey()),
                (bucketKey, rate, burst, permits) -> Mono.error(new IllegalStateException("redis unavailable")),
                request -> Mono.just(expectedDecision));
        GatewayContext context = GatewayContext.create(request(), bearerHeaders());

        StepVerifier.create(preflight.prepare(context))
                .expectNext(context)
                .verifyComplete();

        assertThat(context.routingDecision()).hasValue(expectedDecision);
    }

    @Test
    void preflightStageDefersNextUntilPreflightCompletes() {
        RoutingDecision expectedDecision = decision();
        GatewayPreflight preflight = preflight(
                properties(),
                token -> Mono.just(apiKey()),
                (bucketKey, rate, burst, permits) -> Mono.just(new RateLimitResult(true, 0, 9)),
                request -> Mono.just(expectedDecision));
        GatewayPreflightStage stage = new GatewayPreflightStage(preflight);
        GatewayContext context = GatewayContext.create(request(), bearerHeaders());
        AtomicBoolean chainCalled = new AtomicBoolean(false);
        GatewayChain chain = nextContext -> {
            chainCalled.set(true);
            if (nextContext.routingDecision().isEmpty()) {
                return Mono.error(new AssertionError("routing decision missing before provider call"));
            }
            return Mono.just(GatewayResponse.ok(Map.of("ok", true)));
        };

        Mono<GatewayResponse> result = stage.handle(context, chain);

        assertThat(chainCalled).isFalse();
        StepVerifier.create(result)
                .assertNext(response -> assertThat(response.status().is2xxSuccessful()).isTrue())
                .verifyComplete();
        assertThat(chainCalled).isTrue();
        assertThat(context.routingDecision()).hasValue(expectedDecision);
    }

    private GatewayPreflight preflight(
            GatewayProperties properties,
            com.llmgateway.auth.ApiKeyService apiKeyService,
            com.llmgateway.ratelimit.RateLimiter rateLimiter,
            com.llmgateway.router.ProviderRouter providerRouter) {
        return new GatewayPreflight(
                properties,
                apiKeyService,
                new BearerTokenExtractor(),
                rateLimiter,
                providerRouter);
    }

    private GatewayProperties properties() {
        GatewayProperties properties = new GatewayProperties();
        properties.getRateLimit().setKeyPrefix("bucket");
        return properties;
    }

    private HttpHeaders bearerHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth("gw_test_key");
        return headers;
    }

    private ChatRequest request() {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        return request;
    }

    private ApiKeyInfo apiKey() {
        return new ApiKeyInfo("dev-key", "local-dev", 5, 10);
    }

    private RoutingDecision decision() {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName("deepseek");
        provider.setBaseUrl("https://api.deepseek.com");
        provider.setModels(List.of("deepseek-chat"));
        return new RoutingDecision(provider, List.of(), "model-alias");
    }
}
