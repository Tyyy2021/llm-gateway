package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;

public record RedisVectorSchema(
        String spaceId,
        String spaceHash,
        String indexName,
        String indexPrefix,
        String metadataKey,
        int dimensions,
        boolean initializeSchema,
        String fingerprint) {

    public static RedisVectorSchema from(GatewayProperties.Semantic semantic) {
        RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
                semantic.getVectorStore().getKeyPrefix(),
                semantic.getEmbedding().getSpaceId());
        int dimensions = semantic.getEmbedding().getDimensions();
        String canonical = String.join("\n",
                "schema-version=2",
                "on=HASH",
                "prefix=" + keys.indexPrefix(),
                "namespace_hash=TAG,SEPARATOR_COMMA,CASESENSITIVE,RAW_SHA256",
                "renderer_version=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
                "embedding_space=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
                "vector=HNSW,FLOAT32," + dimensions + ",COSINE");
        return new RedisVectorSchema(
                semantic.getEmbedding().getSpaceId(),
                keys.spaceHash(),
                keys.indexName(),
                keys.indexPrefix(),
                keys.schemaKey(),
                dimensions,
                semantic.getVectorStore().isInitializeSchema(),
                RedisSemanticCacheKeyFactory.sha256(canonical));
    }
}
