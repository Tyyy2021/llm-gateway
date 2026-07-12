package com.llmgateway.semantic;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.pipeline.GatewayContext;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticCacheNamespaceTest {

    @Test
    void namespaceEncodingDoesNotCollideWhenTenantAndModelContainDelimiter() {
        SemanticCacheNamespace namespace = new SemanticCacheNamespace();
        GatewayContext tenantContainsDelimiter = context("a:b", "c");
        GatewayContext modelContainsDelimiter = context("a", "b:c");

        assertThat(namespace.namespace(tenantContainsDelimiter))
                .isNotEqualTo(namespace.namespace(modelContainsDelimiter));
        assertThat(namespace.namespaceHash(tenantContainsDelimiter))
                .isNotEqualTo(namespace.namespaceHash(modelContainsDelimiter));
    }

    @Test
    void namespaceHashIsStableAndDoesNotExposeTenantOrModel() {
        SemanticCacheNamespace namespace = new SemanticCacheNamespace();
        GatewayContext context = context("tenant-a", "deepseek-chat");

        String hash = namespace.namespaceHash(context);

        assertThat(hash).hasSize(64).matches("[0-9a-f]{64}");
        assertThat(hash).isEqualTo(namespace.namespaceHash(context));
        assertThat(hash).doesNotContain("tenant-a", "deepseek-chat");
    }

    private GatewayContext context(String tenant, String model) {
        ChatRequest request = new ChatRequest();
        request.setModel(model);
        request.setMessages(List.of());
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.apiKey(new ApiKeyInfo("key-id", tenant, 10, 10));
        return context;
    }
}
