package com.llmgateway.observability;

import com.llmgateway.pipeline.GatewayContext;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class GatewayObservationFactory {

    public GatewayObservationSnapshot snapshot(GatewayContext context, int status) {
        String cacheStatus = context.cacheStatus();
        SemanticCacheStatus semanticStatus = semanticStatus(context);
        boolean cacheServed = CacheStatuses.cacheServed(cacheStatus);
        boolean providerBacked = context.providerBackedResponse();
        String routedProvider = context.routingDecision()
                .map(decision -> decision.primary().getName())
                .orElse(null);
        String actualProvider = context.actualUpstreamProvider()
                .or(() -> providerBacked ? context.upstreamProvider() : Optional.empty())
                .orElse(null);
        ServedBy servedBy = servedBy(status, cacheStatus, cacheServed, providerBacked);
        String pricingProvider = cacheServed ? routedProvider : firstNonNull(actualProvider, routedProvider);

        return new GatewayObservationSnapshot(
                cacheStatus,
                semanticStatus,
                context.semanticBypassReason().orElse(null),
                servedBy,
                cacheServed,
                context.providerCallAttempted(),
                providerBacked,
                routedProvider,
                actualProvider,
                pricingProvider,
                context.request().getModel(),
                costBasis(cacheStatus, cacheServed, providerBacked),
                CacheStatuses.SEMANTIC_HIT.equals(cacheStatus));
    }

    private SemanticCacheStatus semanticStatus(GatewayContext context) {
        return context.semanticCacheStatus()
                .map(value -> switch (value) {
                    case "HIT" -> SemanticCacheStatus.HIT;
                    case "MISS" -> SemanticCacheStatus.MISS;
                    case "BYPASS" -> SemanticCacheStatus.BYPASS;
                    default -> SemanticCacheStatus.NONE;
                })
                .orElse(SemanticCacheStatus.NONE);
    }

    private ServedBy servedBy(int status, String cacheStatus, boolean cacheServed, boolean providerBacked) {
        if (status >= 400) {
            return ServedBy.ERROR;
        }
        if (CacheStatuses.COALESCED.equals(cacheStatus)) {
            return ServedBy.COALESCED;
        }
        if (cacheServed) {
            return ServedBy.CACHE;
        }
        if (providerBacked) {
            return ServedBy.PROVIDER;
        }
        return ServedBy.NONE;
    }

    private CostBasis costBasis(String cacheStatus, boolean cacheServed, boolean providerBacked) {
        if (CacheStatuses.HIT.equals(cacheStatus)) {
            return CostBasis.EXACT_CACHED_USAGE;
        }
        if (CacheStatuses.COALESCED.equals(cacheStatus)) {
            return CostBasis.COALESCED_LEADER_USAGE;
        }
        if (CacheStatuses.SEMANTIC_HIT.equals(cacheStatus)) {
            return CostBasis.SEMANTIC_COUNTERFACTUAL;
        }
        if (!cacheServed && providerBacked) {
            return CostBasis.PROVIDER_USAGE;
        }
        return CostBasis.NOT_AVAILABLE;
    }

    private String firstNonNull(String first, String second) {
        return first != null ? first : second;
    }
}
