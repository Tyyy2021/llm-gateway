package com.llmgateway.stream;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.auth.ApiKeyService;
import com.llmgateway.auth.BearerTokenExtractor;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.observability.RequestLog;
import com.llmgateway.observability.RequestLogService;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.ratelimit.RateLimiter;
import com.llmgateway.resilience.ResilientCaller;
import com.llmgateway.router.ProviderRouter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

@Component
public class StreamGatewayPipeline {

    private final GatewayProperties properties;
    private final ApiKeyService apiKeyService;
    private final BearerTokenExtractor bearerTokenExtractor;
    private final RateLimiter rateLimiter;
    private final ProviderRouter providerRouter;
    private final ResilientCaller resilientCaller;
    private final MeterRegistry meterRegistry;
    private final RequestLogService requestLogService;

    public StreamGatewayPipeline(
            GatewayProperties properties,
            ApiKeyService apiKeyService,
            BearerTokenExtractor bearerTokenExtractor,
            RateLimiter rateLimiter,
            ProviderRouter providerRouter,
            ResilientCaller resilientCaller,
            MeterRegistry meterRegistry,
            RequestLogService requestLogService) {
        this.properties = properties;
        this.apiKeyService = apiKeyService;
        this.bearerTokenExtractor = bearerTokenExtractor;
        this.rateLimiter = rateLimiter;
        this.providerRouter = providerRouter;
        this.resilientCaller = resilientCaller;
        this.meterRegistry = meterRegistry;
        this.requestLogService = requestLogService;
    }

    public Mono<StreamGatewayResponse> handle(GatewayContext context) {
        return authenticate(context)
                .then(Mono.defer(() -> rateLimit(context)))
                .then(Mono.defer(() -> providerRouter.route(context.request())))
                .doOnNext(context::routingDecision)
                .then(Mono.fromSupplier(() -> response(context)))
                .doOnError(error -> record(context, statusOf(error), "setup_error"));
    }

    private Mono<Void> authenticate(GatewayContext context) {
        return apiKeyService.authenticate(bearerTokenExtractor.extract(context.requestHeaders()))
                .doOnNext(context::apiKey)
                .then();
    }

    private Mono<Void> rateLimit(GatewayContext context) {
        if (!properties.getRateLimit().isEnabled()) {
            return Mono.empty();
        }
        ApiKeyInfo apiKey = context.apiKey()
                .orElseThrow(() -> new IllegalStateException("Stream rate limit requires authenticated ApiKeyInfo"));
        String bucketKey = "%s:{%s}:requests".formatted(properties.getRateLimit().getKeyPrefix(), apiKey.id());

        return rateLimiter.tryAcquire(bucketKey, apiKey.rateQps(), apiKey.burst(), 1)
                .flatMap(result -> {
                    if (result.allowed()) {
                        return Mono.empty();
                    }
                    return Mono.<Void>error(new GatewayException(
                            HttpStatus.TOO_MANY_REQUESTS,
                            "rate_limit_exceeded",
                            "Rate limit exceeded",
                            result.retryAfterMillis()));
                })
                .onErrorResume(error -> {
                    if (properties.getRateLimit().isFailOpen()) {
                        return Mono.empty();
                    }
                    if (error instanceof GatewayException) {
                        return Mono.<Void>error(error);
                    }
                    return Mono.<Void>error(new GatewayException(
                            HttpStatus.SERVICE_UNAVAILABLE,
                            "rate_limiter_unavailable",
                            "Rate limiter is unavailable"));
                });
    }

    private StreamGatewayResponse response(GatewayContext context) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.TEXT_EVENT_STREAM);
        headers.add("x-gateway-request-id", context.requestId());
        headers.add("x-gateway-cache", context.cacheStatus());
        context.apiKey().ifPresent(apiKey -> headers.add("x-gateway-key-id", apiKey.id()));

        Flux<ServerSentEvent<String>> body = instrument(context, resilientCaller.callStream(context));
        return new StreamGatewayResponse(headers, body);
    }

    private Flux<ServerSentEvent<String>> instrument(GatewayContext context, Flux<ServerSentEvent<String>> stream) {
        AtomicBoolean recorded = new AtomicBoolean(false);
        return stream
                .doOnComplete(() -> recordOnce(context, recorded, HttpStatus.OK.value(), "complete"))
                .doOnError(error -> recordOnce(context, recorded, statusOf(error), "error"))
                .doFinally(signalType -> {
                    if (signalType == SignalType.CANCEL) {
                        recordOnce(context, recorded, 499, "cancel");
                    }
                });
    }

    private void recordOnce(GatewayContext context, AtomicBoolean recorded, int status, String terminal) {
        if (recorded.compareAndSet(false, true)) {
            record(context, status, terminal);
        }
    }

    private void record(GatewayContext context, int status, String terminal) {
        long latencyNanos = System.nanoTime() - context.startNanos();
        String provider = context.upstreamProvider()
                .orElseGet(() -> context.routingDecision()
                        .map(decision -> decision.primary().getName())
                        .orElse("none"));
        String keyId = context.apiKey().map(ApiKeyInfo::id).orElse("anonymous");
        String tenant = context.apiKey().map(ApiKeyInfo::tenant).orElse("anonymous");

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

        requestLogService.publish(new RequestLog(
                context.requestId(),
                keyId,
                tenant,
                context.request().getModel(),
                provider,
                context.cacheStatus(),
                status,
                Duration.ofNanos(latencyNanos).toMillis(),
                context.createdAt()));
    }

    private int statusOf(Throwable error) {
        if (error instanceof GatewayException gatewayException) {
            return gatewayException.status().value();
        }
        return 500;
    }
}
