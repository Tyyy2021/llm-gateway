package com.llmgateway.semantic;

import com.llmgateway.config.GatewayProperties;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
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
                new SimpleMeterRegistry());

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
        SemanticDependencyGuard guard = new SemanticDependencyGuard(
                new GatewayProperties(),
                new SimpleMeterRegistry());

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
}
