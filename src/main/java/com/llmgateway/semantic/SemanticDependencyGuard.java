package com.llmgateway.semantic;

import com.llmgateway.config.GatewayProperties;
import com.llmgateway.config.SemanticCacheConfigurationValidator;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

@Component
public class SemanticDependencyGuard {

    private final Map<SemanticDependency, CircuitBreaker> circuitBreakers =
            new EnumMap<>(SemanticDependency.class);

    public SemanticDependencyGuard(
            GatewayProperties properties,
            MeterRegistry meterRegistry,
            SemanticCacheConfigurationValidator validator) {
        Objects.requireNonNull(validator, "validator");
        GatewayProperties.SemanticResilience resilience =
                properties.getCache().getSemantic().getResilience();
        circuitBreakers.put(
                SemanticDependency.EMBEDDING,
                createBreaker(
                        SemanticDependency.EMBEDDING,
                        resilience.getEmbedding(),
                        meterRegistry));
        circuitBreakers.put(
                SemanticDependency.VECTOR_STORE,
                createBreaker(
                        SemanticDependency.VECTOR_STORE,
                        resilience.getVectorStore(),
                        meterRegistry));
    }

    public <T> Mono<T> execute(
            SemanticDependency dependency,
            Duration timeout,
            Supplier<Mono<T>> call) {
        return Mono.defer(call)
                .timeout(timeout)
                .onErrorMap(
                        TimeoutException.class,
                        error -> new SemanticDependencyException(
                                dependency,
                                SemanticDependencyFailure.TIMEOUT,
                                error))
                .transformDeferred(CircuitBreakerOperator.of(circuitBreakers.get(dependency)))
                .onErrorMap(
                        CallNotPermittedException.class,
                        error -> new SemanticDependencyException(
                                dependency,
                                SemanticDependencyFailure.CIRCUIT_OPEN,
                                error));
    }

    CircuitBreaker circuitBreaker(SemanticDependency dependency) {
        return circuitBreakers.get(dependency);
    }

    private CircuitBreaker createBreaker(
            SemanticDependency dependency,
            GatewayProperties.SemanticCircuitBreaker properties,
            MeterRegistry meterRegistry) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(properties.getFailureRateThreshold())
                .slidingWindowSize(properties.getSlidingWindowSize())
                .minimumNumberOfCalls(properties.getMinimumNumberOfCalls())
                .waitDurationInOpenState(properties.getWaitDurationOpen())
                .permittedNumberOfCallsInHalfOpenState(properties.getPermittedCallsHalfOpen())
                .build();
        CircuitBreaker breaker = CircuitBreaker.of(
                "semantic-" + dependency.metricTag(),
                config);
        Gauge.builder(
                        "gateway.semantic.dependency.circuitbreaker.state",
                        breaker,
                        value -> stateValue(value.getState()))
                .tag("dependency", dependency.metricTag())
                .register(meterRegistry);
        return breaker;
    }

    private double stateValue(CircuitBreaker.State state) {
        return switch (state) {
            case CLOSED -> 0;
            case HALF_OPEN -> 1;
            case OPEN, FORCED_OPEN -> 2;
            case DISABLED, METRICS_ONLY -> 0;
        };
    }
}
