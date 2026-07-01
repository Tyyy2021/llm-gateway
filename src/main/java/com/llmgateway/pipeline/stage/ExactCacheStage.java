package com.llmgateway.pipeline.stage;

import com.llmgateway.cache.CacheLookup;
import com.llmgateway.cache.ExactCache;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(200)
public class ExactCacheStage implements GatewayStage {

    private static final String CACHE_CONTROL_HEADER = "x-gateway-cache";
    private static final String CACHE_OFF = "off";

    private final ExactCache exactCache;

    public ExactCacheStage(ExactCache exactCache) {
        this.exactCache = exactCache;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        if (!shouldUseCache(context)) {
            return chain.next(context);
        }

        return exactCache.lookup(context.request())
                .onErrorResume(ex -> Mono.just(CacheLookup.miss(exactCache.keyOf(context.request()))))
                .flatMap(lookup -> {
                    context.cacheKey(lookup.key());
                    if (lookup.hit()) {
                        context.cacheStatus("HIT");
                        return Mono.just(GatewayResponse.ok(lookup.cached()));
                    }
                    context.cacheStatus("MISS");
                    return chain.next(context)
                            .flatMap(response -> writeThroughIfSuccessful(lookup.key(), response));
                });
    }

    private boolean shouldUseCache(GatewayContext context) {
        String header = context.requestHeaders().getFirst(CACHE_CONTROL_HEADER);
        return !CACHE_OFF.equalsIgnoreCase(header) && exactCache.isCacheable(context.request());
    }

    private Mono<GatewayResponse> writeThroughIfSuccessful(String key, GatewayResponse response) {
        if (!HttpStatus.OK.equals(response.status())) {
            return Mono.just(response);
        }
        return exactCache.store(key, response.body())
                .onErrorResume(ex -> Mono.empty())
                .thenReturn(response);
    }
}
