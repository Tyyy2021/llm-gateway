package com.llmgateway.pipeline.stage;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import com.llmgateway.ratelimit.RateLimiter;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(100)
public class RateLimitStage implements GatewayStage {

    private final GatewayProperties properties;
    private final RateLimiter rateLimiter;

    public RateLimitStage(GatewayProperties properties, RateLimiter rateLimiter) {
        this.properties = properties;
        this.rateLimiter = rateLimiter;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        if (!properties.getRateLimit().isEnabled()) {
            return chain.next(context);
        }

        ApiKeyInfo apiKey = context.apiKey()
                .orElseThrow(() -> new IllegalStateException("RateLimitStage requires authenticated ApiKeyInfo"));
        String bucketKey = "%s:{%s}:requests".formatted(properties.getRateLimit().getKeyPrefix(), apiKey.id());

        return rateLimiter.tryAcquire(bucketKey, apiKey.rateQps(), apiKey.burst(), 1)
                .flatMap(result -> {
                    if (result.allowed()) {
                        return chain.next(context);
                    }
                    return Mono.error(new GatewayException(
                            HttpStatus.TOO_MANY_REQUESTS,
                            "rate_limit_exceeded",
                            "Rate limit exceeded",
                            result.retryAfterMillis()));
                })
                .onErrorResume(ex -> {
                    if (properties.getRateLimit().isFailOpen()) {
                        return chain.next(context);
                    }
                    if (ex instanceof GatewayException) {
                        return Mono.error(ex);
                    }
                    return Mono.error(new GatewayException(
                            HttpStatus.SERVICE_UNAVAILABLE,
                            "rate_limiter_unavailable",
                            "Rate limiter is unavailable"));
                });
    }
}
