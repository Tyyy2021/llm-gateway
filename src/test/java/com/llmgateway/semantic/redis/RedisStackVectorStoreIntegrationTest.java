package com.llmgateway.semantic.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.config.SemanticCacheConfigurationValidator;
import com.llmgateway.semantic.CanonicalPromptRenderer;
import com.llmgateway.semantic.ScoredSemanticCacheEntry;
import com.llmgateway.semantic.SemanticCacheEntry;
import com.llmgateway.semantic.SemanticCacheQuery;
import com.llmgateway.semantic.SemanticDependencyGuard;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.lettuce.core.RedisURI;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class RedisStackVectorStoreIntegrationTest extends RedisStackIntegrationTestSupport {
    private static final Instant NOW = Instant.parse("2026-07-11T09:00:00Z");
    private static final String SPACE = "Provider,Model-中文-v1";
    private static final String NS_A = RedisSemanticCacheKeyFactory.sha256(
            "tenant-a:deepseek-chat");
    private static final String NS_B = RedisSemanticCacheKeyFactory.sha256(
            "tenant-b:deepseek-chat");
    private static final float[] UNIT = {1, 0, 0, 0};

    private final AtomicLong sequence = new AtomicLong();
    private LettuceConnectionFactory springConnectionFactory;
    private ReactiveRedisTemplate<byte[], byte[]> rawTemplate;
    private ReactiveStringRedisTemplate stringTemplate;
    private LettuceRedisSearchConnection searchConnection;
    private RedisSearchReactiveCommands commands;
    private RedisVectorSchema schema;
    private RedisVectorIndexManager indexManager;
    private RedisSemanticCacheKeyFactory keys;
    private Float32VectorCodec vectorCodec;
    private SemanticDependencyGuard guard;
    private RedisVectorTelemetry telemetry;
    private RedisStackVectorStore store;

    @BeforeEach
    void setUp() {
        springConnectionFactory = new LettuceConnectionFactory(
                REDIS.getHost(), REDIS.getMappedPort(6379));
        springConnectionFactory.afterPropertiesSet();
        springConnectionFactory.start();
        rawTemplate = new ReactiveRedisTemplate<>(
                springConnectionFactory,
                RedisSerializationContext.byteArray());
        stringTemplate = new ReactiveStringRedisTemplate(springConnectionFactory);
        ReactiveRedisConnection connection = springConnectionFactory.getReactiveConnection();
        connection.serverCommands().flushDb().block();
        connection.closeLater().block();

        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        semantic.setTtl(Duration.ofMinutes(30));
        semantic.setMaxEntriesPerNamespace(100);
        semantic.getEmbedding().setSpaceId(SPACE);
        semantic.getEmbedding().setDimensions(4);
        semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
        semantic.getVectorStore().setTimeout(Duration.ofSeconds(2));

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        schema = RedisVectorSchema.from(semantic);
        keys = new RedisSemanticCacheKeyFactory("llmgw:semantic", SPACE);
        vectorCodec = new Float32VectorCodec();
        searchConnection = new LettuceRedisSearchConnection(redisUri());
        commands = new RedisSearchReactiveCommands(searchConnection);
        indexManager = new RedisVectorIndexManager(
                schema,
                commands,
                new RedisIndexInfoParser(),
                stringTemplate,
                registry);
        guard = new SemanticDependencyGuard(
                properties,
                registry,
                new SemanticCacheConfigurationValidator(properties));
        telemetry = new RedisVectorTelemetry(registry);
        store = storeWithWriter(
                writer(Duration.ofMinutes(30), 100),
                Duration.ofSeconds(2),
                new ObjectMapper());
        indexManager.ensureReady().block();
    }

    @AfterEach
    void tearDown() {
        searchConnection.destroy();
        springConnectionFactory.destroy();
    }

    @Test
    void returnsCosineSimilarityInDescendingOrderWithoutReturningStoredVectors() {
        store.upsert(entry(NS_A, hash("exact"), new float[]{1, 0, 0, 0}, "cached-a"))
                .block();
        store.upsert(entry(NS_A, hash("near"), new float[]{0.8f, 0.2f, 0, 0}, "cached-b"))
                .block();
        store.upsert(entry(NS_A, hash("far"), new float[]{0, 1, 0, 0}, "cached-c"))
                .block();

        List<ScoredSemanticCacheEntry> results = store.search(query(
                NS_A, "chat-v1", SPACE, new float[]{1, 0, 0, 0}, 2)).block();

        assertThat(results).extracting(result -> result.entry().responseBody())
                .containsExactly("cached-a", "cached-b");
        assertThat(results).extracting(ScoredSemanticCacheEntry::similarity)
                .isSortedAccordingTo(Comparator.reverseOrder());
        assertThat(results.getFirst().similarity()).isCloseTo(1.0f, within(0.0001f));
    }

    @ParameterizedTest
    @MethodSource("isolatedQueries")
    void filtersNamespaceRendererAndEmbeddingSpace(SemanticCacheQuery isolatedQuery) {
        store.upsert(entry(NS_A, hash("isolated"), UNIT, "cached")).block();

        assertThat(store.search(isolatedQuery).block()).isEmpty();
    }

    @Test
    void replacesSamePromptAndRoundTripsJsonResponse() {
        String promptHash = hash("replace");
        store.upsert(entry(NS_A, promptHash, UNIT, Map.of("version", 1))).block();
        store.upsert(entry(NS_A, promptHash, UNIT, Map.of("version", 2))).block();

        List<ScoredSemanticCacheEntry> results = store.search(query(
                NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)).block();

        assertThat(results).hasSize(1);
        assertThat(results.getFirst().entry().responseBody())
                .isEqualTo(Map.of("version", 2));
        assertThat(results.getFirst().entry().rendererVersion())
                .isEqualTo(CanonicalPromptRenderer.VERSION);
        assertThat(results.getFirst().entry().embeddingSpace()).isEqualTo(SPACE);
    }

    @Test
    void expiredEntryIsNotReturnedBySearch() {
        RedisStackVectorStore shortTtlStore = storeWithWriter(
                writer(Duration.ofMillis(200), 10),
                Duration.ofSeconds(2),
                new ObjectMapper());
        shortTtlStore.upsert(entry(NS_A, hash("expires"), UNIT, "cached")).block();

        List<ScoredSemanticCacheEntry> results = Mono.delay(Duration.ofMillis(260))
                .then(shortTtlStore.search(query(
                        NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)))
                .block();

        assertThat(results).isEmpty();
    }

    @Test
    void invalidatesReadyAndRecreatesAnIndexRemovedAtRuntime() throws Exception {
        store.upsert(entry(NS_A, hash("recovery"), UNIT, "cached")).block();
        assertThat(indexManager.isReady()).isTrue();
        var dropped = REDIS.execInContainer(
                "redis-cli", "FT.DROPINDEX", schema.indexName());
        assertThat(dropped.getExitCode()).isZero();

        StepVerifier.create(store.search(query(
                        NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)))
                .expectError(RedisSearchException.class)
                .verify();
        assertThat(indexManager.isReady()).isFalse();

        StepVerifier.create(store.search(query(
                        NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)))
                .expectNextMatches(Objects::nonNull)
                .verifyComplete();
        assertThat(indexManager.isReady()).isTrue();
    }

    @Test
    void recordsLowCardinalitySearchAndUpsertMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RedisVectorTelemetry vectorTelemetry = new RedisVectorTelemetry(registry);

        vectorTelemetry.record("search", "success", Duration.ofMillis(12));
        vectorTelemetry.record("upsert", "timeout", Duration.ofMillis(200));

        assertThat(registry.get("gateway.semantic.vector.operations")
                .tags("operation", "search", "outcome", "success")
                .counter().count()).isEqualTo(1);
        assertThat(registry.get("gateway.semantic.vector.duration")
                .tags("operation", "upsert", "outcome", "timeout")
                .timer().count()).isEqualTo(1);
    }

    @Test
    void unavailableRedisReturnsQuickErrorForStageToFailOpen() throws IOException {
        RedisURI unavailableUri = RedisURI.Builder
                .redis("127.0.0.1", closedPort())
                .withTimeout(Duration.ofMillis(100))
                .build();
        LettuceRedisSearchConnection unavailableConnection =
                new LettuceRedisSearchConnection(unavailableUri);
        try {
            RedisSearchReactiveCommands unavailableCommands =
                    new RedisSearchReactiveCommands(unavailableConnection);
            RedisVectorIndexManager unavailableManager = new RedisVectorIndexManager(
                    schema,
                    unavailableCommands,
                    new RedisIndexInfoParser(),
                    stringTemplate,
                    new SimpleMeterRegistry());
            RedisStackVectorStore unavailableStore = new RedisStackVectorStore(
                    schema,
                    unavailableManager,
                    unavailableCommands,
                    new RedisSearchResponseParser(),
                    writer(Duration.ofMinutes(30), 10),
                    vectorCodec,
                    new ObjectMapper(),
                    guard,
                    telemetry,
                    Duration.ofMillis(100));

            long start = System.nanoTime();
            StepVerifier.create(unavailableStore.search(query(
                            NS_A, "chat-v1", SPACE, UNIT, 3)))
                    .expectError()
                    .verify();

            assertThat(unavailableManager.isReady()).isFalse();
            assertThat(Duration.ofNanos(System.nanoTime() - start))
                    .isLessThan(Duration.ofSeconds(1));
        } finally {
            unavailableConnection.destroy();
        }
    }

    private RedisSemanticCacheWriter writer(Duration ttl, int capacity) {
        return new RedisSemanticCacheWriter(
                rawTemplate,
                new ObjectMapper(),
                vectorCodec,
                keys,
                schema,
                ttl,
                capacity);
    }

    private RedisStackVectorStore storeWithWriter(
            RedisSemanticCacheWriter writer,
            Duration timeout,
            ObjectMapper objectMapper) {
        return new RedisStackVectorStore(
                schema,
                indexManager,
                commands,
                new RedisSearchResponseParser(),
                writer,
                vectorCodec,
                objectMapper,
                guard,
                telemetry,
                timeout);
    }

    private SemanticCacheEntry entry(
            String namespaceHash,
            String promptHash,
            float[] vector,
            Object response) {
        Instant createdAt = NOW.plusMillis(sequence.getAndIncrement());
        return new SemanticCacheEntry(
                promptHash,
                namespaceHash.equals(NS_A)
                        ? "tenant-a:deepseek-chat"
                        : "tenant-b:deepseek-chat",
                namespaceHash,
                promptHash,
                CanonicalPromptRenderer.VERSION,
                SPACE,
                vector,
                response,
                createdAt,
                createdAt.plus(Duration.ofMinutes(30)));
    }

    private static SemanticCacheQuery query(
            String namespaceHash,
            String rendererVersion,
            String embeddingSpace,
            float[] vector,
            int topK) {
        String namespace = namespaceHash.equals(NS_A)
                ? "tenant-a:deepseek-chat"
                : "tenant-b:deepseek-chat";
        return new SemanticCacheQuery(
                namespace,
                namespaceHash,
                rendererVersion,
                embeddingSpace,
                vector,
                topK);
    }

    private static Stream<SemanticCacheQuery> isolatedQueries() {
        return Stream.of(
                query(NS_B, "chat-v1", SPACE, UNIT, 3),
                query(NS_A, "chat-v2", SPACE, UNIT, 3),
                query(NS_A, "chat-v1", "other-space", UNIT, 3));
    }

    private static String hash(String value) {
        return RedisSemanticCacheKeyFactory.sha256(value);
    }

    private int closedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
