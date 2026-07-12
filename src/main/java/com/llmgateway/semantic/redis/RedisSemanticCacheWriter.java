package com.llmgateway.semantic.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.semantic.SemanticCacheEntry;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import reactor.core.publisher.Mono;

public final class RedisSemanticCacheWriter {
    private static final Charset UTF_8 = StandardCharsets.UTF_8;

    private final ReactiveRedisTemplate<byte[], byte[]> redisTemplate;
    private final DefaultRedisScript<Long> script;
    private final ObjectMapper objectMapper;
    private final Float32VectorCodec vectorCodec;
    private final RedisSemanticCacheKeyFactory keys;
    private final RedisVectorSchema schema;
    private final Duration ttl;
    private final int maxEntries;

    public RedisSemanticCacheWriter(
            ReactiveRedisTemplate<byte[], byte[]> redisTemplate,
            ObjectMapper objectMapper,
            Float32VectorCodec vectorCodec,
            RedisSemanticCacheKeyFactory keys,
            RedisVectorSchema schema,
            Duration ttl,
            int maxEntries) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.vectorCodec = vectorCodec;
        this.keys = keys;
        this.schema = schema;
        this.ttl = ttl;
        this.maxEntries = maxEntries;
        this.script = new DefaultRedisScript<>();
        this.script.setLocation(new ClassPathResource("redis/semantic_cache_upsert.lua"));
        this.script.setResultType(Long.class);
    }

    public Mono<Long> upsert(SemanticCacheEntry entry) {
        return Mono.fromCallable(() -> arguments(entry))
                .flatMap(arguments -> redisTemplate.execute(
                                script,
                                List.of(
                                        bytes(keys.entryKey(
                                                entry.namespaceHash(), entry.promptHash())),
                                        bytes(keys.namespaceEntriesKey(entry.namespaceHash()))),
                                arguments)
                        .single());
    }

    private List<byte[]> arguments(SemanticCacheEntry entry) throws JsonProcessingException {
        return List.of(
                bytes(entry.namespaceHash()),
                bytes(entry.promptHash()),
                bytes(RedisTagValueCodec.encode(entry.rendererVersion())),
                bytes(RedisTagValueCodec.encode(entry.embeddingSpace())),
                vectorCodec.encode(entry.embedding(), schema.dimensions()),
                objectMapper.writeValueAsBytes(entry.responseBody()),
                bytes(Long.toString(entry.createdAt().toEpochMilli())),
                bytes(Long.toString(ttl.toMillis())),
                bytes(Integer.toString(maxEntries)));
    }

    private byte[] bytes(String value) {
        return value.getBytes(UTF_8);
    }
}
