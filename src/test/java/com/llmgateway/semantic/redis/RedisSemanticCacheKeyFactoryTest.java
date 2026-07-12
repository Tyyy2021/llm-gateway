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
        String prefixHash = RedisSemanticCacheKeyFactory.sha256("llmgw:semantic")
                .substring(0, 16);

        assertThat(keys.spaceHash()).hasSize(16).matches("[0-9a-f]{16}");
        assertThat(keys.entryKey(namespaceHash, promptHash)).isEqualTo(
                "llmgw:semantic:v2:" + keys.spaceHash()
                        + ":entry:{" + namespaceHash + "}:" + promptHash);
        assertThat(keys.namespaceEntriesKey(namespaceHash)).isEqualTo(
                "llmgw:semantic:v2:" + keys.spaceHash()
                        + ":namespace:{" + namespaceHash + "}:entries");
        assertThat(keys.indexName()).isEqualTo(
                "llmgw-semantic-" + prefixHash + "-" + keys.spaceHash() + "-v2");
        assertThat(keys.indexPrefix()).isEqualTo(
                "llmgw:semantic:v2:" + keys.spaceHash() + ":entry:");
        assertThat(keys.schemaKey()).isEqualTo(
                "llmgw:semantic:v2:" + keys.spaceHash() + ":schema");
    }

    @Test
    void differentKeyPrefixesProduceDifferentV2IndexNames() {
        RedisSemanticCacheKeyFactory production =
                new RedisSemanticCacheKeyFactory("prod:semantic", "same-space-v1");
        RedisSemanticCacheKeyFactory staging =
                new RedisSemanticCacheKeyFactory("staging:semantic", "same-space-v1");

        assertThat(production.spaceHash()).isEqualTo(staging.spaceHash());
        assertThat(production.indexPrefix()).isNotEqualTo(staging.indexPrefix());
        assertThat(production.indexName()).isNotEqualTo(staging.indexName());
        assertThat(production.indexName()).endsWith("-v2");
        assertThat(staging.indexName()).endsWith("-v2");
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
