package com.llmgateway.pipeline;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.auth.ApiKeyService;
import com.llmgateway.auth.BearerTokenExtractor;
import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.ratelimit.RateLimiter;
import com.llmgateway.router.ProviderRouter;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class GatewayPreflight {

    private final GatewayProperties properties;
    private final ApiKeyService apiKeyService;
    private final BearerTokenExtractor bearerTokenExtractor;
    private final RateLimiter rateLimiter;
    private final ProviderRouter providerRouter;

    public GatewayPreflight(
            GatewayProperties properties,
            ApiKeyService apiKeyService,
            BearerTokenExtractor bearerTokenExtractor,
            RateLimiter rateLimiter,
            ProviderRouter providerRouter) {
        this.properties = properties;
        this.apiKeyService = apiKeyService;
        this.bearerTokenExtractor = bearerTokenExtractor;
        this.rateLimiter = rateLimiter;
        this.providerRouter = providerRouter;
    }

    public Mono<GatewayContext> prepare(GatewayContext context) {
        return authenticate(context)
                .then(Mono.defer(() -> rateLimit(context)))
                .then(Mono.defer(() -> route(context)))
                .thenReturn(context);
    }

    public Mono<Void> authenticate(GatewayContext context) {
        return Mono.fromCallable(() -> bearerTokenExtractor.extract(context.requestHeaders()))
                .flatMap(apiKeyService::authenticate)
                .doOnNext(context::apiKey)
                .then();
    }

    public Mono<Void> rateLimit(GatewayContext context) {
        return Mono.defer(() -> {
            if (!properties.getRateLimit().isEnabled()) {
                return Mono.<Void>empty();
            }

            ApiKeyInfo apiKey = context.apiKey()
                    .orElseThrow(() -> new IllegalStateException("Rate limiting requires authenticated ApiKeyInfo"));
            String bucketKey = "%s:{%s}:requests".formatted(properties.getRateLimit().getKeyPrefix(), apiKey.id());

            return rateLimiter.tryAcquire(bucketKey, apiKey.rateQps(), apiKey.burst(), 1)
                    .flatMap(result -> {
                        if (result.allowed()) {
                            return Mono.<Void>empty();
                        }
                        return Mono.<Void>error(new GatewayException(
                                HttpStatus.TOO_MANY_REQUESTS,
                                "rate_limit_exceeded",
                                "Rate limit exceeded",
                                result.retryAfterMillis()));
                    })
                    .onErrorResume(error -> {
                        if (properties.getRateLimit().isFailOpen()) {
                            return Mono.<Void>empty();
                        }
                        if (error instanceof GatewayException) {
                            return Mono.<Void>error(error);
                        }
                        return Mono.<Void>error(new GatewayException(
                                HttpStatus.SERVICE_UNAVAILABLE,
                                "rate_limiter_unavailable",
                                "Rate limiter is unavailable"));
                    });
        });
    }

    public Mono<Void> route(GatewayContext context) {
        return Mono.defer(() -> providerRouter.route(context.request())
                .doOnNext(context::routingDecision)
                .then());
    }
}
