package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
}
