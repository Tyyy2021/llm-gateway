package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class RedisVectorIndexManagerIntegrationTest extends RedisStackIntegrationTestSupport {
    private LettuceConnectionFactory springConnectionFactory;
    private ReactiveStringRedisTemplate stringRedisTemplate;
    private LettuceRedisSearchConnection searchConnection;
    private RedisSearchReactiveCommands commands;
    private String spaceId;

    @BeforeEach
    void setUp() {
        springConnectionFactory = new LettuceConnectionFactory(
                REDIS.getHost(), REDIS.getMappedPort(6379));
        springConnectionFactory.afterPropertiesSet();
        springConnectionFactory.start();
        stringRedisTemplate = new ReactiveStringRedisTemplate(springConnectionFactory);

        ReactiveRedisConnection redisConnection = springConnectionFactory.getReactiveConnection();
        redisConnection.serverCommands().flushDb().block();
        redisConnection.closeLater().block();

        searchConnection = new LettuceRedisSearchConnection(redisUri());
        commands = new RedisSearchReactiveCommands(searchConnection);
        spaceId = "index-manager-" + UUID.randomUUID();
    }

    @AfterEach
    void tearDown() {
        searchConnection.destroy();
        springConnectionFactory.destroy();
    }

    @Test
    void initializesIdempotentlyAndUsesOneSchema() {
        RedisVectorIndexManager manager = manager(schema(4, true));

        StepVerifier.create(Flux.range(0, 8)
                        .flatMap(ignored -> manager.ensureReady())
                        .then())
                .verifyComplete();

        assertThat(manager.isReady()).isTrue();
        assertThat(stringRedisTemplate.opsForHash()
                .get(manager.schema().metadataKey(), "fingerprint").block())
                .isEqualTo(manager.schema().fingerprint());
        assertThat(stringRedisTemplate.opsForHash()
                .get(manager.schema().metadataKey(), "field_version").block())
                .isEqualTo("2");
    }

    @Test
    void rejectsAnExistingIndexWithDifferentDimensions() {
        RedisVectorIndexManager fourDimensions = manager(schema(4, true));
        fourDimensions.ensureReady().block();

        RedisVectorIndexManager eightDimensions = manager(schema(8, true));

        StepVerifier.create(eightDimensions.ensureReady())
                .expectError(RedisSchemaMismatchException.class)
                .verify();
    }

    @Test
    void rejectsMismatchedFingerprintAndMissingIndexWhenCreationIsDisabled() {
        RedisVectorIndexManager manager = manager(schema(4, true));
        manager.ensureReady().block();
        stringRedisTemplate.opsForHash()
                .put(manager.schema().metadataKey(), "fingerprint", "wrong")
                .block();

        StepVerifier.create(manager(schema(4, true)).ensureReady())
                .expectError(RedisSchemaMismatchException.class)
                .verify();

        spaceId = "missing-index-" + UUID.randomUUID();
        StepVerifier.create(manager(schema(4, false)).ensureReady())
                .expectError(RedisSchemaMismatchException.class)
                .verify();
    }

    @ParameterizedTest
    @ValueSource(strings = {"namespace_hash", "renderer_version", "embedding_space"})
    void rejectsExistingIndexWithWrongTagSeparator(String mismatchedField) {
        RedisVectorSchema schema = schema(4, true);
        StepVerifier.create(commands.executeStatus(
                        RedisSearchCommand.FT_CREATE,
                        createArguments(schema, mismatchedField, ";", true)))
                .expectNext("OK")
                .verifyComplete();

        StepVerifier.create(manager(schema).ensureReady())
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(RedisSchemaMismatchException.class)
                        .hasMessage("Redis semantic schema mismatch: "
                                + mismatchedField + ".separator"))
                .verify();
    }

    @ParameterizedTest
    @ValueSource(strings = {"namespace_hash", "renderer_version", "embedding_space"})
    void rejectsExistingIndexWithoutCaseSensitiveTag(String mismatchedField) {
        RedisVectorSchema schema = schema(4, true);
        StepVerifier.create(commands.executeStatus(
                        RedisSearchCommand.FT_CREATE,
                        createArguments(schema, mismatchedField, ",", false)))
                .expectNext("OK")
                .verifyComplete();

        StepVerifier.create(manager(schema).ensureReady())
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(RedisSchemaMismatchException.class)
                        .hasMessage("Redis semantic schema mismatch: "
                                + mismatchedField + ".case_sensitive"))
                .verify();
    }

    private List<byte[]> createArguments(
            RedisVectorSchema schema,
            String mismatchedField,
            String mismatchedSeparator,
            boolean mismatchedCaseSensitive) {
        List<String> values = new ArrayList<>(List.of(
                schema.indexName(),
                "ON", "HASH",
                "PREFIX", "1", schema.indexPrefix(),
                "SCHEMA"));
        for (String field : List.of(
                "namespace_hash", "renderer_version", "embedding_space")) {
            values.addAll(List.of(
                    field,
                    "TAG",
                    "SEPARATOR",
                    field.equals(mismatchedField) ? mismatchedSeparator : ","));
            if (!field.equals(mismatchedField) || mismatchedCaseSensitive) {
                values.add("CASESENSITIVE");
            }
        }
        values.addAll(List.of(
                "vector", "VECTOR", "HNSW", "6",
                "TYPE", "FLOAT32",
                "DIM", "4",
                "DISTANCE_METRIC", "COSINE"));
        return ascii(values.toArray(String[]::new));
    }

    private RedisVectorSchema schema(int dimensions, boolean initializeSchema) {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.getEmbedding().setSpaceId(spaceId);
        semantic.getEmbedding().setDimensions(dimensions);
        semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
        semantic.getVectorStore().setInitializeSchema(initializeSchema);
        return RedisVectorSchema.from(semantic);
    }

    private RedisVectorIndexManager manager(RedisVectorSchema schema) {
        return new RedisVectorIndexManager(
                schema,
                commands,
                new RedisIndexInfoParser(),
                stringRedisTemplate,
                new SimpleMeterRegistry());
    }

    private List<byte[]> ascii(String... values) {
        return Arrays.stream(values)
                .map(value -> value.getBytes(StandardCharsets.UTF_8))
                .toList();
    }
}
