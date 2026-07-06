package com.llmgateway.pipeline;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.auth.ApiKeyInfo;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayResponseHeaderFactoryTest {

    private final GatewayResponseHeaderFactory headerFactory = new GatewayResponseHeaderFactory();

    @Test
    void appliesCommonGatewayHeaders() {
        GatewayContext context = context();
        context.cacheStatus("MISS");
        context.apiKey(new ApiKeyInfo("dev-key", "local-dev", 5, 10));
        context.upstreamProvider("deepseek");
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-request-id")).isEqualTo(context.requestId());
        assertThat(headers.getFirst("x-gateway-cache")).isEqualTo("MISS");
        assertThat(headers.getFirst("x-gateway-key-id")).isEqualTo("dev-key");
        assertThat(headers.getFirst("x-gateway-provider")).isEqualTo("deepseek");
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("provider");
    }

    @Test
    void canOmitProviderWhenItIsNotStableForResponseHeaders() {
        GatewayContext context = context();
        context.upstreamProvider("primary");

        HttpHeaders headers = headerFactory.create(context, false);

        assertThat(headers.containsKey("x-gateway-provider")).isFalse();
        assertThat(headers.getFirst("x-gateway-request-id")).isEqualTo(context.requestId());
    }

    @Test
    void semanticHitHeadersDoNotExposeProvider() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.upstreamProvider("deepseek");
        context.providerBackedResponse(false);

        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-cache")).isEqualTo("SEMANTIC_HIT");
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("cache");
        assertThat(headers.getFirst("x-gateway-semantic-cache")).isEqualTo("HIT");
        assertThat(headers.getFirst("x-gateway-provider")).isNull();
    }

    @Test
    void semanticMissProviderHeadersExposeActualProviderOnlyWhenProviderBacked() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-cache")).isEqualTo("SEMANTIC_MISS");
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("provider");
        assertThat(headers.getFirst("x-gateway-semantic-cache")).isEqualTo("MISS");
        assertThat(headers.getFirst("x-gateway-provider")).isEqualTo("deepseek");
    }

    @Test
    void semanticBypassHeadersExposeSafeReason() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-semantic-cache")).isEqualTo("BYPASS");
        assertThat(headers.getFirst("x-gateway-semantic-bypass-reason")).isEqualTo("HIGH_TEMPERATURE");
    }

    @Test
    void internalSemanticReasonIsSanitizedInHeaders() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("PINECONE_TIMEOUT_http://internal");

        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-semantic-bypass-reason")).isEqualTo("INTERNAL_ERROR");
    }

    private GatewayContext context() {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        return GatewayContext.create(request, HttpHeaders.EMPTY);
    }
}
