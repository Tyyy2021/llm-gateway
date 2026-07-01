package com.llmgateway.auth;

import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Service
public class ConfigApiKeyService implements ApiKeyService {

    private final GatewayProperties properties;

    public ConfigApiKeyService(GatewayProperties properties) {
        this.properties = properties;
    }

    @Override
    public Mono<ApiKeyInfo> authenticate(String bearerToken) {
        if (!properties.getAuth().isEnabled()) {
            return Mono.just(new ApiKeyInfo("anonymous", "anonymous", 20, 40));
        }
        if (!StringUtils.hasText(bearerToken)) {
            return Mono.error(unauthorized("Missing bearer token"));
        }

        String tokenHash = sha256Hex(bearerToken);
        return properties.getAuth().getApiKeys().stream()
                .filter(GatewayProperties.ApiKey::isEnabled)
                .filter(key -> constantTimeEquals(normalizeHex(key.getKeyHash()), tokenHash))
                .findFirst()
                .map(key -> Mono.just(new ApiKeyInfo(
                        key.getId(),
                        key.getTenant(),
                        key.getRateQps(),
                        key.getBurst())))
                .orElseGet(() -> Mono.error(unauthorized("Invalid bearer token")));
    }

    private static GatewayException unauthorized(String message) {
        return new GatewayException(HttpStatus.UNAUTHORIZED, "invalid_api_key", message);
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append("%02x".formatted(b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }

    private static String normalizeHex(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }

    private static boolean constantTimeEquals(String left, String right) {
        return MessageDigest.isEqual(
                left.getBytes(StandardCharsets.UTF_8),
                right.getBytes(StandardCharsets.UTF_8));
    }
}
