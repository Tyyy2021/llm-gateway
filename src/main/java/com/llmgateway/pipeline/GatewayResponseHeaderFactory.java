package com.llmgateway.pipeline;

import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;

@Component
public class GatewayResponseHeaderFactory {

    public HttpHeaders create(GatewayContext context, boolean includeProvider) {
        HttpHeaders headers = new HttpHeaders();
        apply(context, headers, includeProvider);
        return headers;
    }

    public void apply(GatewayContext context, HttpHeaders headers, boolean includeProvider) {
        headers.set("x-gateway-request-id", context.requestId());
        headers.set("x-gateway-cache", context.cacheStatus());
        if (includeProvider) {
            context.upstreamProvider().ifPresent(provider ->
                    headers.set("x-gateway-provider", provider));
        }
        context.apiKey().ifPresent(apiKey ->
                headers.set("x-gateway-key-id", apiKey.id()));
    }
}
