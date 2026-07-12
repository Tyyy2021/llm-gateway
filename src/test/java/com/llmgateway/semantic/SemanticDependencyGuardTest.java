package com.llmgateway.semantic;

import com.llmgateway.config.GatewayProperties;
import com.llmgateway.config.SemanticCacheConfigurationValidator;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticDependencyGuardTest {

    @Test
    void timesOutOptionalDependencyWithoutRetrying() {
        AtomicInteger calls = new AtomicInteger();
        GatewayProperties properties = new GatewayProperties();
        SemanticDependencyGuard guard = new SemanticDependencyGuard(
                properties,
                new SimpleMeterRegistry(),
                new SemanticCacheConfigurationValidator(properties));

        StepVerifier.create(guard.execute(
                        SemanticDependency.EMBEDDING,
                        Duration.ofMillis(20),
                        () -> {
                            calls.incrementAndGet();
                            return Mono.never();
                        }))
                .expectErrorMatches(error -> error instanceof SemanticDependencyException exception
                        && exception.dependency() == SemanticDependency.EMBEDDING
                        && exception.failure() == SemanticDependencyFailure.TIMEOUT)
                .verify();

        assertThat(calls).hasValue(1);
    }

    @Test
    void opensOnlyTheFailingDependencyAfterMinimumCalls() {
        GatewayProperties properties = new GatewayProperties();
        SemanticDependencyGuard guard = new SemanticDependencyGuard(
                properties,
                new SimpleMeterRegistry(),
                new SemanticCacheConfigurationValidator(properties));

        for (int attempt = 0; attempt < 10; attempt++) {
            StepVerifier.create(guard.execute(
                            SemanticDependency.EMBEDDING,
                            Duration.ofSeconds(1),
                            () -> Mono.error(new IllegalStateException("failed"))))
                    .expectError()
                    .verify();
        }

        assertThat(guard.circuitBreaker(SemanticDependency.EMBEDDING).getState())
                .isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(guard.circuitBreaker(SemanticDependency.VECTOR_STORE).getState())
                .isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void usesConfiguredCircuitBreakerSettingsForBothDependencies() {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.SemanticResilience resilience = properties.getCache()
                .getSemantic()
                .getResilience();
        configureCircuitBreaker(
                resilience.getEmbedding(),
                37.5f,
                7,
                5,
                Duration.ofMillis(1_234),
                2);
        configureCircuitBreaker(
                resilience.getVectorStore(),
                62.5f,
                11,
                3,
                Duration.ofMillis(2_345),
                4);

        SemanticDependencyGuard guard = new SemanticDependencyGuard(
                properties,
                new SimpleMeterRegistry(),
                new SemanticCacheConfigurationValidator(properties));

        assertCircuitBreakerConfig(
                guard.circuitBreaker(SemanticDependency.EMBEDDING).getCircuitBreakerConfig(),
                37.5f,
                7,
                5,
                1_234L,
                2);
        assertCircuitBreakerConfig(
                guard.circuitBreaker(SemanticDependency.VECTOR_STORE).getCircuitBreakerConfig(),
                62.5f,
                11,
                3,
                2_345L,
                4);
    }

    @Test
    void stateGaugesUseOnlyFixedDependencyTagsAndReflectBreakerState() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayProperties properties = new GatewayProperties();
        SemanticDependencyGuard guard = new SemanticDependencyGuard(
                properties,
                registry,
                new SemanticCacheConfigurationValidator(properties));

        assertThat(registry.find("gateway.semantic.dependency.circuitbreaker.state").gauges())
                .hasSize(2)
                .allSatisfy(gauge -> {
                    assertThat(gauge.getId().getTags()).hasSize(1);
                    assertThat(gauge.getId().getTags().getFirst().getKey())
                            .isEqualTo("dependency");
                })
                .extracting(gauge -> gauge.getId().getTag("dependency"))
                .containsExactlyInAnyOrder("embedding", "vector_store");
        assertThat(gaugeValue(registry, SemanticDependency.EMBEDDING)).isEqualTo(0.0);
        assertThat(gaugeValue(registry, SemanticDependency.VECTOR_STORE)).isEqualTo(0.0);

        guard.circuitBreaker(SemanticDependency.EMBEDDING).transitionToOpenState();
        assertThat(gaugeValue(registry, SemanticDependency.EMBEDDING)).isEqualTo(2.0);

        guard.circuitBreaker(SemanticDependency.EMBEDDING).transitionToHalfOpenState();
        assertThat(gaugeValue(registry, SemanticDependency.EMBEDDING)).isEqualTo(1.0);
    }

    private void configureCircuitBreaker(
            GatewayProperties.SemanticCircuitBreaker circuitBreaker,
            float failureRateThreshold,
            int slidingWindowSize,
            int minimumNumberOfCalls,
            Duration waitDurationOpen,
            int permittedCallsHalfOpen) {
        circuitBreaker.setFailureRateThreshold(failureRateThreshold);
        circuitBreaker.setSlidingWindowSize(slidingWindowSize);
        circuitBreaker.setMinimumNumberOfCalls(minimumNumberOfCalls);
        circuitBreaker.setWaitDurationOpen(waitDurationOpen);
        circuitBreaker.setPermittedCallsHalfOpen(permittedCallsHalfOpen);
    }

    private void assertCircuitBreakerConfig(
            CircuitBreakerConfig config,
            float failureRateThreshold,
            int slidingWindowSize,
            int minimumNumberOfCalls,
            long waitDurationOpenMillis,
            int permittedCallsHalfOpen) {
        assertThat(config.getFailureRateThreshold()).isEqualTo(failureRateThreshold);
        assertThat(config.getSlidingWindowSize()).isEqualTo(slidingWindowSize);
        assertThat(config.getMinimumNumberOfCalls()).isEqualTo(minimumNumberOfCalls);
        assertThat(config.getWaitIntervalFunctionInOpenState().apply(1))
                .isEqualTo(waitDurationOpenMillis);
        assertThat(config.getPermittedNumberOfCallsInHalfOpenState())
                .isEqualTo(permittedCallsHalfOpen);
    }

    private double gaugeValue(
            SimpleMeterRegistry registry,
            SemanticDependency dependency) {
        Gauge gauge = registry.get("gateway.semantic.dependency.circuitbreaker.state")
                .tag("dependency", dependency.metricTag())
                .gauge();
        return gauge.value();
    }
}
