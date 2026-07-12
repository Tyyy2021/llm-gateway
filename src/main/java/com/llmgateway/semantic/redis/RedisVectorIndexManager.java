package com.llmgateway.semantic.redis;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Mono;

public final class RedisVectorIndexManager implements RedisVectorIndexLifecycle {
    private final RedisVectorSchema schema;
    private final RedisSearchReactiveCommands commands;
    private final RedisIndexInfoParser infoParser;
    private final ReactiveHashOperations<String, String, String> metadata;
    private final AtomicBoolean ready = new AtomicBoolean();
    private final AtomicLong indexedDocuments = new AtomicLong();
    private Mono<Void> inFlight;

    public RedisVectorIndexManager(
            RedisVectorSchema schema,
            RedisSearchReactiveCommands commands,
            RedisIndexInfoParser infoParser,
            ReactiveStringRedisTemplate redisTemplate,
            MeterRegistry meterRegistry) {
        this.schema = schema;
        this.commands = commands;
        this.infoParser = infoParser;
        this.metadata = redisTemplate.opsForHash();
        Gauge.builder(
                        "gateway.semantic.index.ready",
                        ready,
                        state -> state.get() ? 1.0 : 0.0)
                .tag("space", schema.spaceHash())
                .register(meterRegistry);
        Gauge.builder(
                        "gateway.semantic.index.documents",
                        indexedDocuments,
                        AtomicLong::doubleValue)
                .tag("space", schema.spaceHash())
                .register(meterRegistry);
    }

    @Override
    public Mono<Void> ensureReady() {
        if (ready.get()) {
            return Mono.empty();
        }
        return initializationAttempt();
    }

    private synchronized Mono<Void> initializationAttempt() {
        if (ready.get()) {
            return Mono.empty();
        }
        if (inFlight == null) {
            inFlight = inspectOrCreate()
                    .flatMap(this::validateStructure)
                    .then(validateMetadata())
                    .doOnSuccess(ignored -> ready.set(true))
                    .doOnError(error -> ready.set(false))
                    .doFinally(signal -> clearInFlight())
                    .cache();
        }
        return inFlight;
    }

    private Mono<RedisIndexInfo> inspectOrCreate() {
        return info().onErrorResume(this::isIndexMissing, error -> {
            if (!schema.initializeSchema()) {
                return Mono.error(new RedisSchemaMismatchException(
                        "Redis semantic index is missing and initialization is disabled"));
            }
            return commands.executeStatus(RedisSearchCommand.FT_CREATE, createArguments())
                    .onErrorResume(this::isIndexAlreadyExists, ignored -> Mono.empty())
                    .then(info());
        });
    }

    public RedisVectorSchema schema() {
        return schema;
    }

    public boolean isReady() {
        return ready.get();
    }

    public void markNotReady() {
        ready.set(false);
        indexedDocuments.set(0);
    }

    private Mono<RedisIndexInfo> info() {
        return commands.executeMulti(
                        RedisSearchCommand.FT_INFO,
                        ascii(schema.indexName()))
                .map(infoParser::parse)
                .doOnNext(info -> indexedDocuments.set(info.numDocs()));
    }

    public Mono<Void> refreshDocumentCount() {
        return info().then();
    }

    private Mono<RedisIndexInfo> validateStructure(RedisIndexInfo info) {
        require("HASH".equalsIgnoreCase(info.keyType()), "key_type");
        require(info.prefixes().equals(List.of(schema.indexPrefix())), "prefixes");
        requireTag(info, "namespace_hash");
        requireTag(info, "renderer_version");
        requireTag(info, "embedding_space");

        RedisIndexAttribute vector = info.attributes().get("vector");
        require(vector != null, "vector");
        require("VECTOR".equalsIgnoreCase(vector.type()), "vector.type");
        require("HNSW".equalsIgnoreCase(vector.algorithm()), "vector.algorithm");
        require("FLOAT32".equalsIgnoreCase(vector.dataType()), "vector.data_type");
        require(Objects.equals(schema.dimensions(), vector.dimensions()), "vector.dim");
        require(
                "COSINE".equalsIgnoreCase(vector.distanceMetric()),
                "vector.distance_metric");
        return Mono.just(info);
    }

    private void requireTag(RedisIndexInfo info, String field) {
        RedisIndexAttribute attribute = info.attributes().get(field);
        require(attribute != null && "TAG".equalsIgnoreCase(attribute.type()), field);
        require(",".equals(attribute.tagSeparator()), field + ".separator");
        require(attribute.caseSensitive(), field + ".case_sensitive");
    }

    private void require(boolean condition, String field) {
        if (!condition) {
            throw new RedisSchemaMismatchException(
                    "Redis semantic schema mismatch: " + field);
        }
    }

    private boolean isIndexMissing(Throwable error) {
        return error instanceof RedisSearchException exception
                && exception.failure() == RedisSearchFailure.INDEX_NOT_FOUND;
    }

    private boolean isIndexAlreadyExists(Throwable error) {
        return error instanceof RedisSearchException exception
                && exception.failure() == RedisSearchFailure.INDEX_ALREADY_EXISTS;
    }

    private synchronized void clearInFlight() {
        inFlight = null;
    }

    private List<byte[]> createArguments() {
        return ascii(
                schema.indexName(),
                "ON", "HASH",
                "PREFIX", "1", schema.indexPrefix(),
                "SCHEMA",
                "namespace_hash", "TAG", "SEPARATOR", ",", "CASESENSITIVE",
                "renderer_version", "TAG", "SEPARATOR", ",", "CASESENSITIVE",
                "embedding_space", "TAG", "SEPARATOR", ",", "CASESENSITIVE",
                "vector", "VECTOR", "HNSW", "6",
                "TYPE", "FLOAT32",
                "DIM", Integer.toString(schema.dimensions()),
                "DISTANCE_METRIC", "COSINE");
    }

    private Map<String, String> expectedMetadata() {
        return Map.of(
                "space_id", schema.spaceId(),
                "dimensions", Integer.toString(schema.dimensions()),
                "distance_metric", "COSINE",
                "field_version", "2",
                "fingerprint", schema.fingerprint());
    }

    private Mono<Void> validateMetadata() {
        return metadata.entries(schema.metadataKey())
                .collectMap(
                        entry -> String.valueOf(entry.getKey()),
                        entry -> String.valueOf(entry.getValue()))
                .flatMap(existing -> {
                    if (existing.isEmpty()) {
                        return metadata.putAll(schema.metadataKey(), expectedMetadata()).then();
                    }
                    if (!existing.equals(expectedMetadata())) {
                        return Mono.error(new RedisSchemaMismatchException(
                                "Redis semantic schema fingerprint does not match configuration"));
                    }
                    return Mono.empty();
                });
    }

    private List<byte[]> ascii(String... values) {
        return Arrays.stream(values)
                .map(value -> value.getBytes(StandardCharsets.UTF_8))
                .toList();
    }
}
