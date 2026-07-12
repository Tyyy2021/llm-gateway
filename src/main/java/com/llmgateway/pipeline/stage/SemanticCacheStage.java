package com.llmgateway.pipeline.stage;

import com.llmgateway.observability.CacheStatuses;
import com.llmgateway.pipeline.GatewayChain;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayStage;
import com.llmgateway.semantic.SemanticBypassReason;
import com.llmgateway.semantic.SemanticCache;
import com.llmgateway.semantic.SemanticCacheLookup;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Autowired;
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

    private final SemanticCache semanticCache;
    private final MeterRegistry meterRegistry;

    public SemanticCacheStage(SemanticCache semanticCache) {
        this(semanticCache, Metrics.globalRegistry);
    }

    @Autowired
    public SemanticCacheStage(SemanticCache semanticCache, MeterRegistry meterRegistry) {
        this.semanticCache = semanticCache;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        long decisionStartNanos = System.nanoTime();
        if (cacheOff(context)) {
            context.semanticLookupResult("SKIPPED");
            context.semanticStoreResult("SKIPPED");
            return chain.next(context);
        }
        if (!semanticCache.isCacheable(context)) {
            if (semanticEnabledButBypassed(context)) {
                markBypass(context);
                context.semanticLookupResult("BYPASS");
                recordLookupDuration(context, "bypass", decisionStartNanos);
            } else {
                context.semanticLookupResult("SKIPPED");
            }
            context.semanticStoreResult("SKIPPED");
            return chain.next(context);
        }
        long lookupStartNanos = System.nanoTime();
        return Mono.defer(() -> semanticCache.lookup(context))
                .materialize()
                .flatMap(signal -> handleLookupSignal(context, chain, signal, lookupStartNanos));
    }

    private Mono<GatewayResponse> handleLookupSignal(
            GatewayContext context,
            GatewayChain chain,
            Signal<SemanticCacheLookup> signal,
            long lookupStartNanos) {
        if (signal.isOnError()) {
            context.semanticBypassReason(SemanticBypassReason.LOOKUP_ERROR.name());
            context.semanticLookupResult("ERROR");
            context.semanticStoreResult("SKIPPED");
            markBypass(context);
            recordLookupDuration(context, "error", lookupStartNanos);
            return chain.next(context);
        }
        SemanticCacheLookup lookup = signal.get();
        if (lookup != null) {
            recordSimilarity(context, lookup);
        }
        if (lookup != null && lookup.hit()) {
            context.cacheStatus(CacheStatuses.SEMANTIC_HIT);
            context.semanticCacheStatus("HIT");
            context.semanticLookupResult("HIT");
            context.semanticStoreResult("SKIPPED");
            recordLookupDuration(context, "hit", lookupStartNanos);
            return Mono.just(GatewayResponse.ok(lookup.cached()));
        }
        context.cacheStatus(CacheStatuses.SEMANTIC_MISS);
        context.semanticCacheStatus("MISS");
        context.semanticLookupResult("MISS");
        recordLookupDuration(context, "miss", lookupStartNanos);
        return chain.next(context)
                .flatMap(response -> writeThrough(context, response))
                .doOnError(error -> context.semanticStoreResult("SKIPPED"));
    }

    private Mono<GatewayResponse> writeThrough(GatewayContext context, GatewayResponse response) {
        long storeStartNanos = System.nanoTime();
        if (!HttpStatus.OK.equals(response.status()) || !context.providerBackedResponse()) {
            context.semanticStoreResult("SKIPPED");
            recordStoreDuration(context, "skipped", storeStartNanos);
            return Mono.just(response);
        }
        return Mono.defer(() -> semanticCache.store(context, response))
                .doOnSuccess(ignored -> {
                    context.semanticStoreResult("SUCCESS");
                    recordStoreDuration(context, "success", storeStartNanos);
                })
                .onErrorResume(ex -> {
                    context.semanticStoreResult("FAILED");
                    recordStoreDuration(context, "error", storeStartNanos);
                    return Mono.empty();
                })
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
        context.cacheStatus(CacheStatuses.SEMANTIC_BYPASS);
        context.semanticCacheStatus("BYPASS");
    }

    private void recordLookupDuration(GatewayContext context, String result, long startNanos) {
        recordDuration("gateway.semantic.cache.lookup.duration", context, result, startNanos);
    }

    private void recordStoreDuration(GatewayContext context, String result, long startNanos) {
        recordDuration("gateway.semantic.cache.store.duration", context, result, startNanos);
    }

    private void recordSimilarity(GatewayContext context, SemanticCacheLookup lookup) {
        if (lookup.similarity() == null) {
            return;
        }
        DistributionSummary.builder("gateway.semantic.cache.similarity")
                .description("Best semantic cache candidate cosine similarity")
                .tag("model", context.request().getModel())
                .tag("result", lookup.hit() ? "hit" : "miss")
                .register(meterRegistry)
                .record(lookup.similarity());
    }

    private void recordDuration(String name, GatewayContext context, String result, long startNanos) {
        Timer.builder(name)
                .publishPercentileHistogram()
                .tag("model", context.request().getModel())
                .tag("result", result)
                .register(meterRegistry)
                .record(Duration.ofNanos(System.nanoTime() - startNanos));
    }
}
