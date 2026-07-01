package com.llmgateway.pipeline.stage;

import com.llmgateway.common.GatewayException;
import com.llmgateway.observability.RequestLog;
import com.llmgateway.observability.RequestLogService;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import com.llmgateway.provider.ProviderException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(-200)
public class ObservabilityStage implements GatewayStage {

    private final MeterRegistry meterRegistry;
    private final RequestLogService requestLogService;

    public ObservabilityStage(MeterRegistry meterRegistry, RequestLogService requestLogService) {
        this.meterRegistry = meterRegistry;
        this.requestLogService = requestLogService;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        return chain.next(context)
                .doOnSuccess(response -> record(context, response.status().value(), null))
                .doOnError(error -> record(context, statusOf(error).value(), error));
    }

    private void record(GatewayContext context, int status, Throwable error) {
        long latencyNanos = System.nanoTime() - context.startNanos();
        String provider = providerTag(context);
        String keyId = context.apiKey()
                .map(apiKey -> apiKey.id())
                .orElse("anonymous");
        String tenant = context.apiKey()
                .map(apiKey -> apiKey.tenant())
                .orElse("anonymous");
        String outcome = status >= 500 ? "server_error" : status >= 400 ? "client_error" : "success";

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

        if (status < 400 && "HIT".equals(context.cacheStatus())) {
            meterRegistry.counter("gateway.cache.hit", "model", context.request().getModel()).increment();
        } else if (status < 400 && "MISS".equals(context.cacheStatus())) {
            meterRegistry.counter("gateway.cache.miss", "model", context.request().getModel()).increment();
        }
        if (status == HttpStatus.TOO_MANY_REQUESTS.value()) {
            meterRegistry.counter("gateway.ratelimit.rejected", "keyId", keyId).increment();
        }
        if (error != null) {
            meterRegistry.counter("gateway.errors", "type", errorType(error)).increment();
        }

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

    private HttpStatus statusOf(Throwable error) {
        if (error instanceof GatewayException gatewayException) {
            return gatewayException.status();
        }
        if (error instanceof ProviderException providerException) {
            HttpStatus status = HttpStatus.resolve(providerException.statusCode());
            return status == null ? HttpStatus.BAD_GATEWAY : status;
        }
        return HttpStatus.INTERNAL_SERVER_ERROR;
    }

    private String providerTag(GatewayContext context) {
        if ("HIT".equals(context.cacheStatus())) {
            return "cache";
        }
        return context.routingDecision()
                .map(decision -> context.upstreamProvider().orElse(decision.primary().getName()))
                .orElse("none");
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
