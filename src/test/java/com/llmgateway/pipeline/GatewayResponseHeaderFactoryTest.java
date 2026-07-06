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

        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-request-id")).isEqualTo(context.requestId());
        assertThat(headers.getFirst("x-gateway-cache")).isEqualTo("MISS");
        assertThat(headers.getFirst("x-gateway-key-id")).isEqualTo("dev-key");
        assertThat(headers.getFirst("x-gateway-provider")).isEqualTo("deepseek");
    }

    @Test
    void canOmitProviderWhenItIsNotStableForResponseHeaders() {
        GatewayContext context = context();
        context.upstreamProvider("primary");

        HttpHeaders headers = headerFactory.create(context, false);

        assertThat(headers.containsKey("x-gateway-provider")).isFalse();
        assertThat(headers.getFirst("x-gateway-request-id")).isEqualTo(context.requestId());
    }

    private GatewayContext context() {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        return GatewayContext.create(request, HttpHeaders.EMPTY);
    }
}
