package com.llmgateway.observability;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.common.GatewayException;
import com.llmgateway.cost.CostRecord;
import com.llmgateway.cost.GatewayCostService;
import com.llmgateway.cost.UsageRecord;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.provider.ProviderException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.SignalType;

@Component
public class GatewayTelemetry {

    private final MeterRegistry meterRegistry;
    private final RequestLogService requestLogService;
    private final GatewayCostService costService;

    public GatewayTelemetry(
            MeterRegistry meterRegistry,
            RequestLogService requestLogService,
            GatewayCostService costService) {
        this.meterRegistry = meterRegistry;
        this.requestLogService = requestLogService;
        this.costService = costService;
    }

    public void recordNonStream(GatewayContext context, GatewayResponse response, Throwable error) {
        recordNonStream(context, response.status().value(), response.body(), error);
    }

    public void recordNonStream(GatewayContext context, int status, Throwable error) {
        recordNonStream(context, status, null, error);
    }

    private void recordNonStream(GatewayContext context, int status, Object responseBody, Throwable error) {
        long latencyNanos = System.nanoTime() - context.startNanos();
        String provider = providerTag(context);
        String keyId = keyId(context);
        String outcome = status >= 500 ? "server_error" : status >= 400 ? "client_error" : "success";
        Optional<CostRecord> costRecord = status < 400
                ? costService.calculate(context, responseBody)
                : Optional.empty();

        meterRegistry.counter(
                "gateway.requests",
                "model", context.request().getModel(),
                "provider", provider,
                "status", String.valueOf(status),
                "outcome", outcome,
                "cache", context.cacheStatus()
        ).increment();

        Timer.builder("gateway.latency")
                .tag("model", context.request().getModel())
                .tag("provider", provider)
                .tag("status", String.valueOf(status))
                .tag("cache", context.cacheStatus())
                .register(meterRegistry)
                .record(Duration.ofNanos(latencyNanos));

        if (status < 400) {
            switch (context.cacheStatus()) {
                case "HIT" -> meterRegistry.counter("gateway.cache.hit", "model", context.request().getModel()).increment();
                case "MISS" -> meterRegistry.counter("gateway.cache.miss", "model", context.request().getModel()).increment();
                case "COALESCED" -> meterRegistry.counter(
                        "gateway.cache.coalesced",
                        "model", context.request().getModel()).increment();
                default -> {
                }
            }
        }
        if (status == HttpStatus.TOO_MANY_REQUESTS.value()) {
            meterRegistry.counter("gateway.ratelimit.rejected", "keyId", keyId).increment();
        }
        if (error != null) {
            meterRegistry.counter("gateway.errors", "type", errorType(error)).increment();
        }
        costRecord.ifPresent(cost -> recordCostMetrics(context, cost));

        publishRequestLog(context, provider, status, latencyNanos, costRecord);
    }

    public Flux<ServerSentEvent<String>> instrumentStream(
            GatewayContext context,
            Flux<ServerSentEvent<String>> stream) {
        AtomicBoolean recorded = new AtomicBoolean(false);
        AtomicReference<UsageRecord> usage = new AtomicReference<>();
        return stream
                .doOnNext(event -> costService.extractUsageFromJson(event.data()).ifPresent(usage::set))
                .doOnComplete(() -> recordStreamOnce(
                        context,
                        recorded,
                        HttpStatus.OK.value(),
                        "complete",
                        Optional.ofNullable(usage.get()).flatMap(value -> costService.calculate(context, value))))
                .doOnError(error -> recordStreamOnce(context, recorded, statusOf(error).value(), "error"))
                .doFinally(signalType -> {
                    if (signalType == SignalType.CANCEL) {
                        recordStreamOnce(context, recorded, 499, "cancel");
                    }
                });
    }

    public void recordStreamSetupError(GatewayContext context, Throwable error) {
        recordStream(context, statusOf(error).value(), "setup_error");
    }

    public HttpStatus statusOf(Throwable error) {
        if (error instanceof GatewayException gatewayException) {
            return gatewayException.status();
        }
        if (error instanceof ProviderException providerException) {
            HttpStatus status = HttpStatus.resolve(providerException.statusCode());
            return status == null ? HttpStatus.BAD_GATEWAY : status;
        }
        return HttpStatus.INTERNAL_SERVER_ERROR;
    }

    private void recordStreamOnce(GatewayContext context, AtomicBoolean recorded, int status, String terminal) {
        recordStreamOnce(context, recorded, status, terminal, Optional.empty());
    }

    private void recordStreamOnce(
            GatewayContext context,
            AtomicBoolean recorded,
            int status,
            String terminal,
            Optional<CostRecord> costRecord) {
        if (recorded.compareAndSet(false, true)) {
            recordStream(context, status, terminal, costRecord);
        }
    }

    private void recordStream(GatewayContext context, int status, String terminal) {
        recordStream(context, status, terminal, Optional.empty());
    }

    private void recordStream(
            GatewayContext context,
            int status,
            String terminal,
            Optional<CostRecord> costRecord) {
        long latencyNanos = System.nanoTime() - context.startNanos();
        String provider = providerTag(context);

        meterRegistry.counter(
                "gateway.stream.requests",
                "model", context.request().getModel(),
                "provider", provider,
                "status", String.valueOf(status),
                "terminal", terminal
        ).increment();

        Timer.builder("gateway.stream.latency")
                .tag("model", context.request().getModel())
                .tag("provider", provider)
                .tag("status", String.valueOf(status))
                .tag("terminal", terminal)
                .register(meterRegistry)
                .record(Duration.ofNanos(latencyNanos));

        costRecord.ifPresent(cost -> recordCostMetrics(context, cost));
        publishRequestLog(context, provider, status, latencyNanos, costRecord);
    }

    private void recordCostMetrics(GatewayContext context, CostRecord cost) {
        meterRegistry.counter(
                "gateway.tokens",
                "model", context.request().getModel(),
                "provider", cost.pricedProvider(),
                "direction", "input",
                "cache", context.cacheStatus()
        ).increment(cost.usage().inputTokens());
        meterRegistry.counter(
                "gateway.tokens",
                "model", context.request().getModel(),
                "provider", cost.pricedProvider(),
                "direction", "output",
                "cache", context.cacheStatus()
        ).increment(cost.usage().outputTokens());
        if (cost.costUsd() > 0) {
            meterRegistry.counter(
                    "gateway.cost.usd",
                    "model", context.request().getModel(),
                    "provider", cost.pricedProvider(),
                    "cache", context.cacheStatus()
            ).increment(cost.costUsd());
        }
        if (cost.savedUsd() > 0) {
            meterRegistry.counter(
                    "gateway.cost.saved.usd",
                    "model", context.request().getModel(),
                    "provider", cost.pricedProvider(),
                    "cache", context.cacheStatus()
            ).increment(cost.savedUsd());
        }
    }

    private void publishRequestLog(
            GatewayContext context,
            String provider,
            int status,
            long latencyNanos,
            Optional<CostRecord> costRecord) {
        int inputTokens = costRecord.map(cost -> cost.usage().inputTokens()).orElse(0);
        int outputTokens = costRecord.map(cost -> cost.usage().outputTokens()).orElse(0);
        requestLogService.publish(new RequestLog(
                context.requestId(),
                keyId(context),
                tenant(context),
                context.request().getModel(),
                provider,
                context.cacheStatus(),
                status,
                inputTokens,
                outputTokens,
                costRecord.map(CostRecord::costUsd).orElse(0.0),
                costRecord.map(CostRecord::savedUsd).orElse(0.0),
                Duration.ofNanos(latencyNanos).toMillis(),
                context.createdAt()));
    }

    private String providerTag(GatewayContext context) {
        if ("HIT".equals(context.cacheStatus()) || "COALESCED".equals(context.cacheStatus())) {
            return "cache";
        }
        return context.routingDecision()
                .map(decision -> context.upstreamProvider().orElse(decision.primary().getName()))
                .orElse("none");
    }

    private String keyId(GatewayContext context) {
        return context.apiKey().map(ApiKeyInfo::id).orElse("anonymous");
    }

    private String tenant(GatewayContext context) {
        return context.apiKey().map(ApiKeyInfo::tenant).orElse("anonymous");
    }

    private String errorType(Throwable error) {
        if (error instanceof GatewayException gatewayException) {
            return gatewayException.type();
        }
        if (error instanceof ProviderException) {
            return "upstream_error";
        }
        return error.getClass().getSimpleName();
    }
}
