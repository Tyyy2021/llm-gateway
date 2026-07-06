package com.llmgateway.pipeline.stage;

import com.llmgateway.cache.CacheLookup;
import com.llmgateway.cache.ExactCache;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@Order(200)
public class ExactCacheStage implements GatewayStage {

    private static final String CACHE_CONTROL_HEADER = "x-gateway-cache";
    private static final String CACHE_OFF = "off";
    private static final String CACHE_COALESCED = "COALESCED";

    private final ExactCache exactCache;
    private final ConcurrentMap<String, Mono<GatewayResponse>> inflight = new ConcurrentHashMap<>();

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
                    return singleFlight(
                            lookup.key(),
                            context,
                            () -> chain.next(context)
                                    .flatMap(response -> writeThroughIfSuccessful(lookup.key(), response, context)));
                });
    }

    private boolean shouldUseCache(GatewayContext context) {
        String header = context.requestHeaders().getFirst(CACHE_CONTROL_HEADER);
        return !CACHE_OFF.equalsIgnoreCase(header) && exactCache.isCacheable(context.request());
    }

    private Mono<GatewayResponse> writeThroughIfSuccessful(
            String key,
            GatewayResponse response,
            GatewayContext context) {
        if (!HttpStatus.OK.equals(response.status()) || !context.providerBackedResponse()) {
            return Mono.just(response);
        }
        return exactCache.store(key, response.body())
                .onErrorResume(ex -> Mono.empty())
                .thenReturn(response);
    }

    private Mono<GatewayResponse> singleFlight(
            String key,
            GatewayContext context,
            Supplier<Mono<GatewayResponse>> sourceSupplier) {
        AtomicBoolean owner = new AtomicBoolean(false);
        return inflight.computeIfAbsent(key, ignored -> {
            owner.set(true);
            AtomicReference<Mono<GatewayResponse>> self = new AtomicReference<>();
            Mono<GatewayResponse> shared = sourceSupplier.get()
                    .doFinally(signalType -> inflight.remove(key, self.get()))
                    .cache();
            self.set(shared);
            return shared;
        }).doFirst(() -> {
            if (!owner.get()) {
                context.cacheStatus(CACHE_COALESCED);
            }
        });
    }
}
