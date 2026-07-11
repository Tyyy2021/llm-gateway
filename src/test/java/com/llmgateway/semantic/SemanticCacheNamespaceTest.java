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
    void namespaceHashIsStableAndDoesNotExposeTenantOrModel() {
        SemanticCacheNamespace namespace = new SemanticCacheNamespace();
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setMessages(List.of());
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.apiKey(new ApiKeyInfo("key-id", "tenant-a", 10, 10));

        String hash = namespace.namespaceHash(context);

        assertThat(hash).hasSize(64).matches("[0-9a-f]{64}");
        assertThat(hash).isEqualTo(namespace.namespaceHash(context));
        assertThat(hash).doesNotContain("tenant-a", "deepseek-chat");
    }
}
