package com.llmgateway.semantic;

import com.llmgateway.auth.ApiKeyInfo;
import com.llmgateway.pipeline.GatewayContext;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.springframework.stereotype.Component;

@Component
public class SemanticCacheNamespace {

    public String namespace(GatewayContext context) {
        String tenant = context.apiKey().map(ApiKeyInfo::tenant).orElse("anonymous");
        String model = context.request().getModel();
        return encode(tenant) + encode(model);
    }

    public String namespaceHash(GatewayContext context) {
        return hash(namespace(context));
    }

    String hash(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(
                    value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is not available", error);
        }
    }

    private String encode(String value) {
        return value.length() + ":" + value;
    }
}
