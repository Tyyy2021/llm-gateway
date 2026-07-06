package com.llmgateway.auth;

import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Service
public class ConfigApiKeyService implements ApiKeyService {

    private final GatewayProperties properties;
    private final Map<String, ApiKeyInfo> apiKeysByHash;

    public ConfigApiKeyService(GatewayProperties properties) {
        this.properties = properties;
        this.apiKeysByHash = properties.getAuth().getApiKeys().stream()
                .filter(GatewayProperties.ApiKey::isEnabled)
                .collect(Collectors.toUnmodifiableMap(
                        key -> normalizeHex(key.getKeyHash()),
                        key -> new ApiKeyInfo(
                                key.getId(),
                                key.getTenant(),
                                key.getRateQps(),
                                key.getBurst())));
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
        ApiKeyInfo apiKey = apiKeysByHash.get(tokenHash);
        if (apiKey == null) {
            return Mono.error(unauthorized("Invalid bearer token"));
        }
        return Mono.just(apiKey);
    }

    private static GatewayException unauthorized(String message) {
        return new GatewayException(HttpStatus.UNAUTHORIZED, "invalid_api_key", message);
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }

    private static String normalizeHex(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }
}
