package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.regex.Pattern;

public final class RedisSemanticCacheKeyFactory {
    private static final String SCHEMA_VERSION = "v2";
    private static final Pattern SHA_256 = Pattern.compile("[0-9a-f]{64}");

    private final String keyPrefix;
    private final String prefixHash;
    private final String spaceHash;

    public RedisSemanticCacheKeyFactory(String keyPrefix, String spaceId) {
        if (keyPrefix == null || keyPrefix.isBlank() || spaceId == null || spaceId.isBlank()) {
            throw new IllegalArgumentException(
                    "Redis key prefix and embedding space are required");
        }
        this.keyPrefix = keyPrefix.replaceFirst(":+$", "");
        this.prefixHash = sha256(this.keyPrefix).substring(0, 16);
        this.spaceHash = sha256(spaceId).substring(0, 16);
    }

    public String spaceHash() {
        return spaceHash;
    }

    public String entryKey(String namespaceHash, String promptHash) {
        requireHash(namespaceHash);
        requireHash(promptHash);
        return indexPrefix() + "{" + namespaceHash + "}:" + promptHash;
    }

    public String namespaceEntriesKey(String namespaceHash) {
        requireHash(namespaceHash);
        return versionedPrefix()
                + ":namespace:{" + namespaceHash + "}:entries";
    }

    public String indexName() {
        return "llmgw-semantic-" + prefixHash + "-" + spaceHash + "-v2";
    }

    public String indexPrefix() {
        return versionedPrefix() + ":entry:";
    }

    public String schemaKey() {
        return versionedPrefix() + ":schema";
    }

    private String versionedPrefix() {
        return keyPrefix + ":" + SCHEMA_VERSION + ":" + spaceHash;
    }

    static String sha256(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is not available", error);
        }
    }

    private void requireHash(String value) {
        if (value == null || !SHA_256.matcher(value).matches()) {
            throw new IllegalArgumentException(
                    "Redis semantic identifiers must be lowercase SHA-256 hex");
        }
    }
}
