package com.llmgateway.semantic.redis;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisSemanticCacheKeyFactoryTest {

    @Test
    void buildsHashtaggedKeysWithoutRawTenantOrModel() {
        RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
                "llmgw:semantic:",
                "qwen-text-embedding-v4-1024-v1");
        String namespaceHash = "a".repeat(64);
        String promptHash = "b".repeat(64);

        assertThat(keys.spaceHash()).hasSize(16).matches("[0-9a-f]{16}");
        assertThat(keys.entryKey(namespaceHash, promptHash)).isEqualTo(
                "llmgw:semantic:" + keys.spaceHash()
                        + ":entry:{" + namespaceHash + "}:" + promptHash);
        assertThat(keys.namespaceEntriesKey(namespaceHash)).isEqualTo(
                "llmgw:semantic:" + keys.spaceHash()
                        + ":namespace:{" + namespaceHash + "}:entries");
        assertThat(keys.indexName()).isEqualTo(
                "llmgw-semantic-" + keys.spaceHash() + "-v1");
        assertThat(keys.indexPrefix()).isEqualTo(
                "llmgw:semantic:" + keys.spaceHash() + ":entry:");
        assertThat(keys.schemaKey()).isEqualTo(
                "llmgw:semantic:" + keys.spaceHash() + ":schema");
    }

    @Test
    void rejectsUnhashedNamespaceAndPromptIdentifiers() {
        RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
                "llmgw:semantic", "space-v1");

        assertThatThrownBy(() -> keys.entryKey("tenant-a:model", "prompt"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Redis semantic identifiers must be lowercase SHA-256 hex");
    }
}
