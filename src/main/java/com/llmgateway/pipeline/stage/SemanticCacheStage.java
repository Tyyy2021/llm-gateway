package com.llmgateway.pipeline.stage;

import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import com.llmgateway.semantic.SemanticBypassReason;
import com.llmgateway.semantic.SemanticCache;
import com.llmgateway.semantic.SemanticCacheLookup;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Signal;

@Component
@Order(300)
public class SemanticCacheStage implements GatewayStage {

    private static final String CACHE_CONTROL_HEADER = "x-gateway-cache";
    private static final String CACHE_OFF = "off";
    private static final String STATUS_HIT = "SEMANTIC_HIT";
    private static final String STATUS_MISS = "SEMANTIC_MISS";
    private static final String STATUS_BYPASS = "SEMANTIC_BYPASS";

    private final SemanticCache semanticCache;

    public SemanticCacheStage(SemanticCache semanticCache) {
        this.semanticCache = semanticCache;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        if (cacheOff(context)) {
            return chain.next(context);
        }
        if (!semanticCache.isCacheable(context)) {
            if (semanticEnabledButBypassed(context)) {
                markBypass(context);
            }
            return chain.next(context);
        }
        return semanticCache.lookup(context)
                .materialize()
                .flatMap(signal -> handleLookupSignal(context, chain, signal));
    }

    private Mono<GatewayResponse> handleLookupSignal(
            GatewayContext context,
            GatewayChain chain,
            Signal<SemanticCacheLookup> signal) {
        if (signal.isOnError()) {
            context.semanticBypassReason(SemanticBypassReason.LOOKUP_ERROR.name());
            markBypass(context);
            return chain.next(context);
        }
        SemanticCacheLookup lookup = signal.get();
        if (lookup != null && lookup.hit()) {
            context.cacheStatus(STATUS_HIT);
            context.semanticCacheStatus("HIT");
            return Mono.just(GatewayResponse.ok(lookup.cached()));
        }
        context.cacheStatus(STATUS_MISS);
        context.semanticCacheStatus("MISS");
        return chain.next(context)
                .flatMap(response -> writeThrough(context, response));
    }

    private Mono<GatewayResponse> writeThrough(GatewayContext context, GatewayResponse response) {
        if (!HttpStatus.OK.equals(response.status()) || !context.providerBackedResponse()) {
            return Mono.just(response);
        }
        return semanticCache.store(context, response)
                .onErrorResume(ex -> Mono.empty())
                .thenReturn(response);
    }

    private boolean cacheOff(GatewayContext context) {
        return CACHE_OFF.equalsIgnoreCase(context.requestHeaders().getFirst(CACHE_CONTROL_HEADER));
    }

    private boolean semanticEnabledButBypassed(GatewayContext context) {
        return context.semanticBypassReason()
                .filter(reason -> !SemanticBypassReason.DISABLED.name().equals(reason)
                        && !SemanticBypassReason.CACHE_OFF.name().equals(reason))
                .isPresent();
    }

    private void markBypass(GatewayContext context) {
        context.cacheStatus(STATUS_BYPASS);
        context.semanticCacheStatus("BYPASS");
    }
}
