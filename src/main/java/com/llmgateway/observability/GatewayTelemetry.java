package com.llmgateway.observability;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.common.GatewayException;
import com.llmgateway.cost.CostObservation;
import com.llmgateway.cost.CostRecord;
import com.llmgateway.cost.GatewayCostService;
import com.llmgateway.cost.UsageRecord;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.provider.ProviderException;
import com.llmgateway.semantic.SemanticBypassReason;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.beans.factory.annotation.Autowired;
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
    private final GatewayObservationFactory observationFactory;

    @Autowired
    public GatewayTelemetry(
            MeterRegistry meterRegistry,
            RequestLogService requestLogService,
            GatewayCostService costService,
            GatewayObservationFactory observationFactory) {
        this.meterRegistry = meterRegistry;
        this.requestLogService = requestLogService;
        this.costService = costService;
        this.observationFactory = observationFactory;
    }

    public GatewayTelemetry(
            MeterRegistry meterRegistry,
            RequestLogService requestLogService,
            GatewayCostService costService) {
        this(meterRegistry, requestLogService, costService, new GatewayObservationFactory());
    }

    public void recordNonStream(GatewayContext context, GatewayResponse response, Throwable error) {
        recordNonStream(context, response.status().value(), response.body(), error);
    }

    public void recordNonStream(GatewayContext context, int status, Throwable error) {
        recordNonStream(context, status, null, error);
    }

    private void recordNonStream(GatewayContext context, int status, Object responseBody, Throwable error) {
        long latencyNanos = System.nanoTime() - context.startNanos();
        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, status);
        String provider = providerTag(context, snapshot);
        String keyId = keyId(context);
        String outcome = status >= 500 ? "server_error" : status >= 400 ? "client_error" : "success";
        Optional<CostObservation> costObservation = status < 400
                ? costService.observe(snapshot, responseBody)
                : Optional.of(notCalculatedCost(snapshot, errorCostNotCalculatedReason(snapshot)));
        Optional<CostObservation> calculatedCost = costObservation
                .filter(cost -> cost.actualCostCalculated() || cost.savedCostCalculated());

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
        recordSemanticDecision(context, snapshot);
        recordSemanticErrors(context);
        if (status == HttpStatus.TOO_MANY_REQUESTS.value()) {
            meterRegistry.counter("gateway.ratelimit.rejected", "keyId", keyId).increment();
        }
        if (error != null) {
            meterRegistry.counter("gateway.errors", "type", errorType(error)).increment();
        }
        calculatedCost.ifPresent(cost -> recordCostMetrics(context, snapshot, provider, cost));

        publishRequestLog(context, snapshot, provider, status, latencyNanos, costObservation);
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
        String provider = streamProviderTag(context);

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
        publishStreamRequestLog(context, provider, status, latencyNanos, costRecord);
    }

    private void recordCostMetrics(GatewayContext context, CostRecord cost) {
        meterRegistry.counter(
                "gateway.tokens",
                "model", context.request().getModel(),
                "provider", cost.pricedProvider(),
                "pricing_provider", cost.pricedProvider(),
                "direction", "input",
                "cache", context.cacheStatus(),
                "basis", "PROVIDER_USAGE"
        ).increment(cost.usage().inputTokens());
        meterRegistry.counter(
                "gateway.tokens",
                "model", context.request().getModel(),
                "provider", cost.pricedProvider(),
                "pricing_provider", cost.pricedProvider(),
                "direction", "output",
                "cache", context.cacheStatus(),
                "basis", "PROVIDER_USAGE"
        ).increment(cost.usage().outputTokens());
        if (cost.costUsd() > 0) {
            meterRegistry.counter(
                    "gateway.cost.usd",
                    "model", context.request().getModel(),
                    "provider", cost.pricedProvider(),
                    "pricing_provider", cost.pricedProvider(),
                    "cache", context.cacheStatus(),
                    "basis", "PROVIDER_USAGE"
            ).increment(cost.costUsd());
        }
        if (cost.savedUsd() > 0) {
            meterRegistry.counter(
                    "gateway.cost.saved.usd",
                    "model", context.request().getModel(),
                    "provider", cost.pricedProvider(),
                    "pricing_provider", cost.pricedProvider(),
                    "cache", context.cacheStatus(),
                    "basis", "PROVIDER_USAGE"
            ).increment(cost.savedUsd());
        }
    }

    private void recordCostMetrics(
            GatewayContext context,
            GatewayObservationSnapshot snapshot,
            String provider,
            CostObservation cost) {
        meterRegistry.counter(
                "gateway.tokens",
                "model", context.request().getModel(),
                "provider", provider,
                "pricing_provider", cost.pricingProvider(),
                "direction", "input",
                "cache", snapshot.cacheStatus(),
                "basis", cost.costBasis().name()
        ).increment(cost.usage().inputTokens());
        meterRegistry.counter(
                "gateway.tokens",
                "model", context.request().getModel(),
                "provider", provider,
                "pricing_provider", cost.pricingProvider(),
                "direction", "output",
                "cache", snapshot.cacheStatus(),
                "basis", cost.costBasis().name()
        ).increment(cost.usage().outputTokens());
        if (cost.costUsd() > 0) {
            meterRegistry.counter(
                    "gateway.cost.usd",
                    "model", context.request().getModel(),
                    "provider", provider,
                    "pricing_provider", cost.pricingProvider(),
                    "cache", snapshot.cacheStatus(),
                    "basis", cost.costBasis().name()
            ).increment(cost.costUsd());
        }
        if (cost.savedUsd() > 0) {
            meterRegistry.counter(
                    "gateway.cost.saved.usd",
                    "model", context.request().getModel(),
                    "provider", provider,
                    "pricing_provider", cost.pricingProvider(),
                    "cache", snapshot.cacheStatus(),
                    "basis", cost.costBasis().name()
            ).increment(cost.savedUsd());
        }
    }

    private void publishRequestLog(
            GatewayContext context,
            GatewayObservationSnapshot snapshot,
            String provider,
            int status,
            long latencyNanos,
            Optional<CostObservation> costObservation) {
        int inputTokens = costObservation.map(CostObservation::usage)
                .map(UsageRecord::inputTokens)
                .orElse(0);
        int outputTokens = costObservation.map(CostObservation::usage)
                .map(UsageRecord::outputTokens)
                .orElse(0);
        requestLogService.publish(new RequestLog(
                context.requestId(),
                keyId(context),
                tenant(context),
                context.request().getModel(),
                provider,
                context.cacheStatus(),
                semanticStatusForLog(snapshot),
                snapshot.semanticBypassReason(),
                snapshot.servedBy().name(),
                snapshot.providerCallAttempted(),
                snapshot.providerBackedResponse(),
                snapshot.routedProvider(),
                snapshot.actualUpstreamProvider(),
                costObservation.map(CostObservation::pricingProvider).orElse(snapshot.pricingProvider()),
                status,
                inputTokens,
                outputTokens,
                costObservation.map(CostObservation::costUsd).orElse(0.0),
                costObservation.map(CostObservation::savedUsd).orElse(0.0),
                costObservation.map(CostObservation::savedCostEstimated).orElse(false),
                costObservation.map(cost -> cost.costBasis().name()).orElse(snapshot.costBasis().name()),
                costObservation.map(CostObservation::notCalculatedReason).orElse(null),
                context.semanticLookupResult().orElse(null),
                context.semanticStoreResult().orElse(null),
                Duration.ofNanos(latencyNanos).toMillis(),
                context.createdAt()));
    }

    private void publishStreamRequestLog(
            GatewayContext context,
            String provider,
            int status,
            long latencyNanos,
            Optional<CostRecord> costRecord) {
        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, status);
        int inputTokens = costRecord.map(cost -> cost.usage().inputTokens()).orElse(0);
        int outputTokens = costRecord.map(cost -> cost.usage().outputTokens()).orElse(0);
        requestLogService.publish(new RequestLog(
                context.requestId(),
                keyId(context),
                tenant(context),
                context.request().getModel(),
                provider,
                context.cacheStatus(),
                semanticStatusForLog(snapshot),
                snapshot.semanticBypassReason(),
                snapshot.servedBy().name(),
                snapshot.providerCallAttempted(),
                snapshot.providerBackedResponse(),
                snapshot.routedProvider(),
                snapshot.actualUpstreamProvider(),
                costRecord.map(CostRecord::pricedProvider).orElse(snapshot.pricingProvider()),
                status,
                inputTokens,
                outputTokens,
                costRecord.map(CostRecord::costUsd).orElse(0.0),
                costRecord.map(CostRecord::savedUsd).orElse(0.0),
                false,
                costRecord.isPresent() ? CostBasis.PROVIDER_USAGE.name() : CostBasis.NOT_AVAILABLE.name(),
                costRecord.isPresent() ? null : streamCostNotCalculatedReason(context, status),
                context.semanticLookupResult().orElse(null),
                context.semanticStoreResult().orElse(null),
                Duration.ofNanos(latencyNanos).toMillis(),
                context.createdAt()));
    }

    private void recordSemanticDecision(GatewayContext context, GatewayObservationSnapshot snapshot) {
        if (snapshot.semanticCacheStatus() == SemanticCacheStatus.NONE) {
            return;
        }
        meterRegistry.counter(
                "gateway.semantic.cache.decisions",
                "model", context.request().getModel(),
                "decision", snapshot.semanticCacheStatus().name().toLowerCase(Locale.ROOT),
                "reason", semanticReasonForMetrics(snapshot.semanticBypassReason())
        ).increment();
    }

    private void recordSemanticErrors(GatewayContext context) {
        if (context.semanticLookupResult().filter("ERROR"::equals).isPresent()) {
            meterRegistry.counter(
                    "gateway.semantic.cache.errors",
                    "model", context.request().getModel(),
                    "operation", "lookup"
            ).increment();
        }
        if (context.semanticStoreResult().filter("FAILED"::equals).isPresent()) {
            meterRegistry.counter(
                    "gateway.semantic.cache.errors",
                    "model", context.request().getModel(),
                    "operation", "store"
            ).increment();
        }
    }

    private String providerTag(GatewayContext context, GatewayObservationSnapshot snapshot) {
        return switch (snapshot.servedBy()) {
            case CACHE, COALESCED -> "cache";
            case PROVIDER -> snapshot.actualUpstreamProvider() == null ? "unknown" : snapshot.actualUpstreamProvider();
            case ERROR -> snapshot.actualUpstreamProvider() == null
                    ? context.upstreamProvider().orElse("none")
                    : snapshot.actualUpstreamProvider();
            case NONE -> "none";
        };
    }

    private CostObservation notCalculatedCost(GatewayObservationSnapshot snapshot, String reason) {
        return new CostObservation(
                null,
                snapshot.pricingProvider(),
                snapshot.pricingModel(),
                0.0,
                0.0,
                false,
                false,
                false,
                CostBasis.NOT_AVAILABLE,
                reason);
    }

    private String errorCostNotCalculatedReason(GatewayObservationSnapshot snapshot) {
        return snapshot.providerCallAttempted() ? "PROVIDER_FAILURE" : "REQUEST_REJECTED";
    }

    private String streamCostNotCalculatedReason(GatewayContext context, int status) {
        if (status >= 400) {
            return context.providerCallAttempted() ? "PROVIDER_FAILURE" : "REQUEST_REJECTED";
        }
        return "NO_USAGE";
    }

    private String streamProviderTag(GatewayContext context) {
        return context.actualUpstreamProvider()
                .or(context::upstreamProvider)
                .or(() -> context.routingDecision().map(decision -> decision.primary().getName()))
                .orElse("none");
    }

    private String semanticStatusForLog(GatewayObservationSnapshot snapshot) {
        if (snapshot.semanticCacheStatus() == SemanticCacheStatus.NONE) {
            return null;
        }
        return snapshot.semanticCacheStatus().name();
    }

    private String semanticReasonForMetrics(String reason) {
        if (reason == null) {
            return "none";
        }
        try {
            return SemanticBypassReason.valueOf(reason).name();
        } catch (IllegalArgumentException ex) {
            return "INTERNAL_ERROR";
        }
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
