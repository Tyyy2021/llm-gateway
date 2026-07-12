package com.llmgateway.semantic.redis;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;

public final class RedisVectorTelemetry {
    private final MeterRegistry registry;

    public RedisVectorTelemetry(MeterRegistry registry) {
        this.registry = registry;
    }

    public void record(String operation, String outcome, Duration duration) {
        Counter.builder("gateway.semantic.vector.operations")
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(registry)
                .increment();
        Timer.builder("gateway.semantic.vector.duration")
                .publishPercentileHistogram()
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(registry)
                .record(duration);
    }
}
