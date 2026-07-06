package com.llmgateway.semantic;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.pipeline.GatewayContext;
import org.springframework.stereotype.Component;

@Component
public class SemanticCacheNamespace {

    public String namespace(GatewayContext context) {
        String tenant = context.apiKey().map(ApiKeyInfo::tenant).orElse("anonymous");
        return tenant + ":" + context.request().getModel();
    }
}
