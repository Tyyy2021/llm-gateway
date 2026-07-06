package com.llmgateway.observability;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.router.RoutingDecision;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayObservationSnapshotTest {

    private final GatewayObservationFactory factory = new GatewayObservationFactory();

    @Test
    void exactHitIsCacheServedWithoutSemanticParticipation() {
        GatewayContext context = context();
        context.cacheStatus("HIT");
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.cacheServed()).isTrue();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.NONE);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.CACHE);
        assertThat(snapshot.providerCallAttempted()).isFalse();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.pricingProvider()).isEqualTo("deepseek");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.EXACT_CACHED_USAGE);
        assertThat(snapshot.savedCostEstimated()).isFalse();
    }

    @Test
    void semanticHitIsCacheServedWithCounterfactualCostBasis() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.cacheServed()).isTrue();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.HIT);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.CACHE);
        assertThat(snapshot.providerCallAttempted()).isFalse();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.routedProvider()).isEqualTo("deepseek");
        assertThat(snapshot.actualUpstreamProvider()).isNull();
        assertThat(snapshot.pricingProvider()).isEqualTo("deepseek");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.SEMANTIC_COUNTERFACTUAL);
        assertThat(snapshot.savedCostEstimated()).isTrue();
    }

    @Test
    void semanticMissProviderSuccessIsProviderServed() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("openai");
        context.routingDecision(decision("deepseek", "openai"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.cacheServed()).isFalse();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.MISS);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.PROVIDER);
        assertThat(snapshot.providerCallAttempted()).isTrue();
        assertThat(snapshot.providerBackedResponse()).isTrue();
        assertThat(snapshot.routedProvider()).isEqualTo("deepseek");
        assertThat(snapshot.actualUpstreamProvider()).isEqualTo("openai");
        assertThat(snapshot.pricingProvider()).isEqualTo("openai");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.PROVIDER_USAGE);
        assertThat(snapshot.savedCostEstimated()).isFalse();
    }

    @Test
    void semanticBypassProviderFailureIsErrorServed() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.providerCallAttempted(true);
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 502);

        assertThat(snapshot.cacheServed()).isFalse();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.BYPASS);
        assertThat(snapshot.semanticBypassReason()).isEqualTo("HIGH_TEMPERATURE");
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.ERROR);
        assertThat(snapshot.providerCallAttempted()).isTrue();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.pricingProvider()).isEqualTo("deepseek");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.NOT_AVAILABLE);
    }

    @Test
    void cacheOffDoesNotCountAsSemanticDecision() {
        GatewayContext context = context();
        context.cacheStatus("BYPASS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.NONE);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.PROVIDER);
        assertThat(snapshot.cacheServed()).isFalse();
    }

    private GatewayContext context() {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        return GatewayContext.create(request, HttpHeaders.EMPTY);
    }

    private RoutingDecision decision(String primaryName, String... fallbacks) {
        GatewayProperties.Provider primary = provider(primaryName);
        return new RoutingDecision(
                primary,
                Arrays.stream(fallbacks).map(this::provider).toList(),
                "model-alias");
    }

    private GatewayProperties.Provider provider(String name) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(name);
        provider.setModels(List.of("deepseek-chat"));
        provider.setBaseUrl("https://api.example.com");
        return provider;
    }
}
