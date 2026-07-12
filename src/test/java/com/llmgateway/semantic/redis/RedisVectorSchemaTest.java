package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisVectorSchemaTest {

    @Test
    void fingerprintsCompleteV2SchemaContract() {
        GatewayProperties.Semantic semantic =
                new GatewayProperties().getCache().getSemantic();
        semantic.getVectorStore().setKeyPrefix("llmgw:semantic:");
        semantic.getEmbedding().setSpaceId("qwen-text-embedding-v4-1024-v1");
        semantic.getEmbedding().setDimensions(1_024);
        RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
                "llmgw:semantic:",
                "qwen-text-embedding-v4-1024-v1");

        RedisVectorSchema schema = RedisVectorSchema.from(semantic);
        String canonical = String.join("\n",
                "schema-version=2",
                "on=HASH",
                "prefix=" + keys.indexPrefix(),
                "namespace_hash=TAG,SEPARATOR_COMMA,CASESENSITIVE,RAW_SHA256",
                "renderer_version=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
                "embedding_space=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
                "vector=HNSW,FLOAT32,1024,COSINE");

        assertThat(schema.fingerprint())
                .isEqualTo(RedisSemanticCacheKeyFactory.sha256(canonical));
    }
}
