package com.llmgateway.resilience;

import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.provider.LlmProvider;
import com.llmgateway.provider.ProviderRegistry;
import com.llmgateway.router.RoutingDecision;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.reactor.retry.RetryOperator;
import io.github.resilience4j.reactor.timelimiter.TimeLimiterOperator;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.timelimiter.TimeLimiter;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class DefaultResilientCaller implements ResilientCaller {

    private final GatewayProperties properties;
    private final ProviderRegistry providerRegistry;
    private final ProviderErrorClassifier errorClassifier;
    private final MeterRegistry meterRegistry;
    private final ConcurrentMap<String, CircuitBreaker> circuitBreakers = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Retry> retries = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, TimeLimiter> timeLimiters = new ConcurrentHashMap<>();

    public DefaultResilientCaller(
            GatewayProperties properties,
            ProviderRegistry providerRegistry,
            ProviderErrorClassifier errorClassifier,
            MeterRegistry meterRegistry) {
        this.properties = properties;
        this.providerRegistry = providerRegistry;
        this.errorClassifier = errorClassifier;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public Mono<Object> call(GatewayContext context) {
        return callCandidate(context, candidates(context), 0);
    }

    @Override
    public Flux<ServerSentEvent<String>> callStream(GatewayContext context) {
        return callStreamCandidate(context, candidates(context), 0);
    }

    private List<GatewayProperties.Provider> candidates(GatewayContext context) {
        RoutingDecision decision = context.routingDecision()
                .orElseThrow(() -> new IllegalStateException("ResilientCaller requires RoutingDecision"));
        List<GatewayProperties.Provider> candidates = new ArrayList<>();
        candidates.add(decision.primary());
        candidates.addAll(decision.fallbacks());
        return List.copyOf(candidates);
    }

    private Mono<Object> callCandidate(GatewayContext context, List<GatewayProperties.Provider> candidates, int index) {
        GatewayProperties.Provider provider = candidates.get(index);
        context.providerCallAttempted(true);
        context.upstreamProvider(provider.getName());
        boolean fallback = index > 0;

        return callProvider(context, provider, fallback)
                .onErrorResume(error -> {
                    if (canFallback(candidates, index, error)) {
                        recordFallback(context, provider, nextProvider(candidates, index));
                        return callCandidate(context, candidates, index + 1);
                    }
                    return Mono.error(error);
                });
    }

    private Mono<Object> callProvider(GatewayContext context, GatewayProperties.Provider provider, boolean fallback) {
        LlmProvider implementation = providerRegistry.providerFor(provider);
        CircuitBreaker circuitBreaker = circuitBreaker(provider);
        Retry retry = retry(provider);
        TimeLimiter timeLimiter = timeLimiter(provider);

        return implementation.chat(context.request(), provider)
                .transformDeferred(TimeLimiterOperator.of(timeLimiter))
                .transformDeferred(RetryOperator.of(retry))
                // The circuit breaker is intentionally outside retry: one gateway request is one health sample.
                // Retry absorbs transient provider jitter without multiplying breaker failure counts per attempt.
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
                .doOnNext(response -> context.actualUpstreamProvider(provider.getName()))
                .doOnSuccess(response -> recordProviderCall(context, provider, fallback, "success"))
                .doOnError(error -> recordProviderCall(context, provider, fallback, "error"));
    }

    private Flux<ServerSentEvent<String>> callStreamCandidate(
            GatewayContext context,
            List<GatewayProperties.Provider> candidates,
            int index) {
        GatewayProperties.Provider provider = candidates.get(index);
        context.providerCallAttempted(true);
        context.upstreamProvider(provider.getName());
        boolean fallback = index > 0;

        return callProviderStream(context, provider, fallback)
                .switchOnFirst((signal, stream) -> {
                    if (signal.isOnError() && canFallback(candidates, index, signal.getThrowable())) {
                        recordFallback(context, provider, nextProvider(candidates, index));
                        return callStreamCandidate(context, candidates, index + 1);
                    }
                    return stream;
                });
    }

    private Flux<ServerSentEvent<String>> callProviderStream(
            GatewayContext context,
            GatewayProperties.Provider provider,
            boolean fallback) {
        LlmProvider implementation = providerRegistry.providerFor(provider);
        CircuitBreaker circuitBreaker = circuitBreaker(provider);

        return implementation.chatStream(context.request(), provider)
                .timeout(properties.getResilience().getTimeout())
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
                .doOnNext(event -> {
                    context.actualUpstreamProvider(provider.getName());
                    context.providerBackedResponse(true);
                })
                .doOnComplete(() -> recordProviderStreamCall(context, provider, fallback, "success"))
                .doOnCancel(() -> recordProviderStreamCall(context, provider, fallback, "cancel"))
                .doOnError(error -> recordProviderStreamCall(context, provider, fallback, "error"));
    }

    private boolean canFallback(List<GatewayProperties.Provider> candidates, int index, Throwable error) {
        return index + 1 < candidates.size() && errorClassifier.fallbackable(error);
    }

    private GatewayProperties.Provider nextProvider(List<GatewayProperties.Provider> candidates, int index) {
        return candidates.get(index + 1);
    }

    private void recordFallback(
            GatewayContext context,
            GatewayProperties.Provider from,
            GatewayProperties.Provider to) {
        meterRegistry.counter(
                "gateway.provider.fallbacks",
                "from", from.getName(),
                "to", to.getName(),
                "model", context.request().getModel()
        ).increment();
    }

    private void recordProviderCall(
            GatewayContext context,
            GatewayProperties.Provider provider,
            boolean fallback,
            String outcome) {
        meterRegistry.counter(
                "gateway.provider.calls",
                "provider", provider.getName(),
                "model", context.request().getModel(),
                "fallback", String.valueOf(fallback),
                "outcome", outcome
        ).increment();
    }

    private void recordProviderStreamCall(
            GatewayContext context,
            GatewayProperties.Provider provider,
            boolean fallback,
            String outcome) {
        meterRegistry.counter(
                "gateway.provider.stream.calls",
                "provider", provider.getName(),
                "model", context.request().getModel(),
                "fallback", String.valueOf(fallback),
                "outcome", outcome
        ).increment();
    }

    private CircuitBreaker circuitBreaker(GatewayProperties.Provider provider) {
        return circuitBreakers.computeIfAbsent(provider.getName(), name -> {
            GatewayProperties.CircuitBreaker cb = properties.getResilience().getCircuitBreaker();
            CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                    .failureRateThreshold(cb.getFailureRateThreshold())
                    .slidingWindowSize(cb.getSlidingWindowSize())
                    .minimumNumberOfCalls(cb.getMinimumNumberOfCalls())
                    .waitDurationInOpenState(cb.getWaitDurationOpen())
                    .permittedNumberOfCallsInHalfOpenState(cb.getPermittedCallsHalfOpen())
                    .recordException(errorClassifier::fallbackable)
                    .build();
            CircuitBreaker circuitBreaker = CircuitBreaker.of(name, config);
            Gauge.builder("gateway.circuitbreaker.state", circuitBreaker, DefaultResilientCaller::stateValue)
                    .tag("provider", name)
                    .register(meterRegistry);
            return circuitBreaker;
        });
    }

    private static double stateValue(CircuitBreaker circuitBreaker) {
        return switch (circuitBreaker.getState()) {
            case CLOSED, METRICS_ONLY -> 0.0;
            case HALF_OPEN -> 0.5;
            case OPEN, FORCED_OPEN -> 1.0;
            case DISABLED -> -1.0;
        };
    }

    private Retry retry(GatewayProperties.Provider provider) {
        return retries.computeIfAbsent(provider.getName(), name -> {
            GatewayProperties.Retry retry = properties.getResilience().getRetry();
            RetryConfig config = RetryConfig.custom()
                    .maxAttempts(retry.getMaxAttempts())
                    .waitDuration(retry.getBackoff())
                    .retryOnException(errorClassifier::retryable)
                    .build();
            Retry resilienceRetry = Retry.of(name, config);
            resilienceRetry.getEventPublisher().onRetry(event -> meterRegistry.counter(
                    "gateway.provider.retries",
                    "provider", name,
                    "event", event.getEventType().name()
            ).increment());
            return resilienceRetry;
        });
    }

    private TimeLimiter timeLimiter(GatewayProperties.Provider provider) {
        return timeLimiters.computeIfAbsent(provider.getName(), name -> {
            TimeLimiterConfig config = TimeLimiterConfig.custom()
                    .timeoutDuration(properties.getResilience().getTimeout())
                    .cancelRunningFuture(true)
                    .build();
            return TimeLimiter.of(name, config);
        });
    }
}
