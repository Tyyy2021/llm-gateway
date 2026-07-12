package com.llmgateway.semantic.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.semantic.CanonicalPromptRenderer;
import com.llmgateway.semantic.SemanticCacheEntry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class RedisSemanticCacheWriterIntegrationTest extends RedisStackIntegrationTestSupport {
    private static final Instant NOW = Instant.parse("2026-07-11T08:00:00Z");
    private static final String SPACE = "writer-space-v1";
    private static final String NS = RedisSemanticCacheKeyFactory.sha256(
            "tenant-a:deepseek-chat");

    private LettuceConnectionFactory connectionFactory;
    private ReactiveRedisTemplate<byte[], byte[]> rawTemplate;
    private RedisSemanticCacheKeyFactory keys;
    private RedisVectorSchema schema;
    private RedisSemanticCacheWriter writer;

    @BeforeEach
    void setUp() {
        connectionFactory = new LettuceConnectionFactory(
                REDIS.getHost(), REDIS.getMappedPort(6379));
        connectionFactory.afterPropertiesSet();
        connectionFactory.start();
        rawTemplate = new ReactiveRedisTemplate<>(
                connectionFactory,
                RedisSerializationContext.byteArray());
        ReactiveRedisConnection connection = connectionFactory.getReactiveConnection();
        connection.serverCommands().flushDb().block();
        connection.closeLater().block();

        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.getEmbedding().setSpaceId(SPACE);
        semantic.getEmbedding().setDimensions(4);
        semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
        schema = RedisVectorSchema.from(semantic);
        keys = new RedisSemanticCacheKeyFactory("llmgw:semantic", SPACE);
        writer = writer(Duration.ofMinutes(30), 10);
    }

    @AfterEach
    void tearDown() {
        connectionFactory.destroy();
    }

    @Test
    void writesOnlyEncodedMetadataAndBinaryPayload() {
        SemanticCacheEntry entry = entry("a".repeat(64), "b".repeat(64), NOW, 4);

        StepVerifier.create(writer.upsert(entry))
                .expectNext(0L)
                .verifyComplete();

        byte[] key = bytes(keys.entryKey(entry.namespaceHash(), entry.promptHash()));
        Map<byte[], byte[]> fields = rawTemplate.<byte[], byte[]>opsForHash().entries(key)
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .block();
        assertThat(utf8Field(fields, "namespace_hash")).isEqualTo(entry.namespaceHash());
        assertThat(utf8Field(fields, "prompt_hash")).isEqualTo(entry.promptHash());
        assertThat(utf8Field(fields, "renderer_version"))
                .isEqualTo(RedisTagValueCodec.encode(entry.rendererVersion()));
        assertThat(utf8Field(fields, "renderer_version"))
                .isNotEqualTo(entry.rendererVersion());
        assertThat(utf8Field(fields, "embedding_space"))
                .isEqualTo(RedisTagValueCodec.encode(entry.embeddingSpace()));
        assertThat(utf8Field(fields, "embedding_space"))
                .isNotEqualTo(entry.embeddingSpace());
        assertThat(binaryField(fields, "vector")).hasSize(4 * Float.BYTES);
        assertThat(fields.keySet()).extracting(this::utf8)
                .doesNotContain("prompt", "normalized_prompt", "tenant", "model");
    }

    @Test
    void replacesSamePromptAndEvictsOldestBeyondCapacity() {
        writerWithCapacity(2).upsert(entry(NS, hash("one"), NOW, 4)).block();
        writerWithCapacity(2).upsert(entry(NS, hash("two"), NOW.plusMillis(1), 4)).block();
        long evicted = writerWithCapacity(2)
                .upsert(entry(NS, hash("three"), NOW.plusMillis(2), 4)).block();

        assertThat(evicted).isEqualTo(1);
        assertThat(rawTemplate.hasKey(bytes(keys.entryKey(NS, hash("one")))).block())
                .isFalse();
        assertThat(rawTemplate.hasKey(bytes(keys.entryKey(NS, hash("two")))).block())
                .isTrue();
        assertThat(rawTemplate.hasKey(bytes(keys.entryKey(NS, hash("three")))).block())
                .isTrue();
    }

    @Test
    void entryExpiresAndCapacityKeyLivesLonger() {
        RedisSemanticCacheWriter shortTtlWriter = writer(Duration.ofMillis(200), 10);
        SemanticCacheEntry entry = entry(NS, hash("ttl"), NOW, 4);
        shortTtlWriter.upsert(entry).block();

        byte[] entryKey = bytes(keys.entryKey(NS, hash("ttl")));
        byte[] capacityKey = bytes(keys.namespaceEntriesKey(NS));
        Duration entryTtl = rawTemplate.getExpire(entryKey).block();
        Duration capacityTtl = rawTemplate.getExpire(capacityKey).block();

        assertThat(entryTtl).isPositive();
        assertThat(capacityTtl).isGreaterThan(entryTtl);

        Boolean entryExists = Mono.delay(Duration.ofMillis(260))
                .then(rawTemplate.hasKey(entryKey))
                .block();

        assertThat(entryExists).isFalse();
    }

    @Test
    void concurrentWritesNeverExceedNamespaceCapacity() {
        RedisSemanticCacheWriter bounded = writerWithCapacity(5);

        StepVerifier.create(Flux.range(0, 20)
                        .flatMap(index -> bounded.upsert(entry(
                                NS,
                                hash("concurrent-" + index),
                                NOW.plusMillis(index),
                                4)))
                        .then())
                .verifyComplete();

        Long zsetSize = rawTemplate.opsForZSet()
                .size(bytes(keys.namespaceEntriesKey(NS)))
                .block();
        Long hashCount = rawTemplate.keys(bytes(keys.indexPrefix() + "*"))
                .count()
                .block();
        assertThat(zsetSize).isEqualTo(5);
        assertThat(hashCount).isEqualTo(5);
    }

    private RedisSemanticCacheWriter writer(Duration ttl, int capacity) {
        return new RedisSemanticCacheWriter(
                rawTemplate,
                new ObjectMapper(),
                new Float32VectorCodec(),
                keys,
                schema,
                ttl,
                capacity);
    }

    private RedisSemanticCacheWriter writerWithCapacity(int capacity) {
        return writer(Duration.ofMinutes(30), capacity);
    }

    private SemanticCacheEntry entry(
            String namespaceHash,
            String promptHash,
            Instant createdAt,
            int dimensions) {
        float[] vector = new float[dimensions];
        vector[0] = 1.0f;
        return new SemanticCacheEntry(
                promptHash,
                "tenant-a:deepseek-chat",
                namespaceHash,
                promptHash,
                CanonicalPromptRenderer.VERSION,
                SPACE,
                vector,
                Map.of("answer", promptHash),
                createdAt,
                createdAt.plus(Duration.ofMinutes(30)));
    }

    private String hash(String value) {
        return RedisSemanticCacheKeyFactory.sha256(value);
    }

    private byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private String utf8(byte[] value) {
        return new String(value, StandardCharsets.UTF_8);
    }

    private byte[] binaryField(Map<byte[], byte[]> fields, String name) {
        return fields.entrySet().stream()
                .filter(entry -> utf8(entry.getKey()).equals(name))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElseThrow();
    }

    private String utf8Field(Map<byte[], byte[]> fields, String name) {
        return utf8(binaryField(fields, name));
    }
}
