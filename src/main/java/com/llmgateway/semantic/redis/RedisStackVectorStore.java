package com.llmgateway.semantic.redis;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.semantic.ScoredSemanticCacheEntry;
import com.llmgateway.semantic.SemanticCacheCandidate;
import com.llmgateway.semantic.SemanticCacheEntry;
import com.llmgateway.semantic.SemanticCacheQuery;
import com.llmgateway.semantic.SemanticDependency;
import com.llmgateway.semantic.SemanticDependencyException;
import com.llmgateway.semantic.SemanticDependencyFailure;
import com.llmgateway.semantic.SemanticDependencyGuard;
import com.llmgateway.semantic.VectorStore;
import io.lettuce.core.RedisConnectionException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.springframework.dao.DataAccessException;
import reactor.core.publisher.Mono;

public final class RedisStackVectorStore implements VectorStore {
    private final RedisVectorSchema schema;
    private final RedisVectorIndexManager indexManager;
    private final RedisSearchReactiveCommands commands;
    private final RedisSearchResponseParser searchParser;
    private final RedisSemanticCacheWriter writer;
    private final Float32VectorCodec vectorCodec;
    private final ObjectMapper objectMapper;
    private final SemanticDependencyGuard guard;
    private final RedisVectorTelemetry telemetry;
    private final Duration timeout;

    public RedisStackVectorStore(
            RedisVectorSchema schema,
            RedisVectorIndexManager indexManager,
            RedisSearchReactiveCommands commands,
            RedisSearchResponseParser searchParser,
            RedisSemanticCacheWriter writer,
            Float32VectorCodec vectorCodec,
            ObjectMapper objectMapper,
            SemanticDependencyGuard guard,
            RedisVectorTelemetry telemetry,
            Duration timeout) {
        this.schema = schema;
        this.indexManager = indexManager;
        this.commands = commands;
        this.searchParser = searchParser;
        this.writer = writer;
        this.vectorCodec = vectorCodec;
        this.objectMapper = objectMapper;
        this.guard = guard;
        this.telemetry = telemetry;
        this.timeout = timeout;
    }

    @Override
    public Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query) {
        return timed("search", () -> guard.execute(
                SemanticDependency.VECTOR_STORE,
                timeout,
                () -> indexManager.ensureReady()
                        .then(commands.executeMulti(
                                RedisSearchCommand.FT_SEARCH,
                                searchArguments(query)))
                        .map(searchParser::parseSearch)
                        .map(result -> toEntries(query, result))));
    }

    @Override
    public Mono<Void> upsert(SemanticCacheEntry entry) {
        return timed("upsert", () -> guard.execute(
                        SemanticDependency.VECTOR_STORE,
                        timeout,
                        () -> indexManager.ensureReady()
                                .then(writer.upsert(entry))
                                .then(indexManager.refreshDocumentCount()
                                        .onErrorResume(error -> {
                                            indexManager.markNotReady();
                                            return Mono.empty();
                                        }))))
                .then();
    }

    private List<byte[]> searchArguments(SemanticCacheQuery query) {
        String encodedRenderer = RedisTagValueCodec.encode(query.rendererVersion());
        String encodedSpace = RedisTagValueCodec.encode(query.embeddingSpace());
        String filter = "(@namespace_hash:{"
                + RedisTagEscaper.escape(query.namespaceHash())
                + "} @renderer_version:{"
                + RedisTagEscaper.escape(encodedRenderer)
                + "} @embedding_space:{"
                + RedisTagEscaper.escape(encodedSpace)
                + "})=>[KNN " + query.topK()
                + " @vector $query_vector AS vector_distance]";

        List<byte[]> arguments = new ArrayList<>();
        addAscii(arguments,
                schema.indexName(),
                filter,
                "PARAMS", "2", "query_vector");
        arguments.add(vectorCodec.encode(query.vector(), schema.dimensions()));
        addAscii(arguments,
                "SORTBY", "vector_distance", "ASC",
                "LIMIT", "0", Integer.toString(query.topK()),
                "RETURN", "7",
                "namespace_hash",
                "prompt_hash",
                "renderer_version",
                "embedding_space",
                "response",
                "created_at",
                "vector_distance",
                "TIMEOUT", Long.toString(timeout.toMillis()),
                "DIALECT", "2");
        return arguments;
    }

    private void addAscii(List<byte[]> target, String... values) {
        Arrays.stream(values)
                .map(value -> value.getBytes(StandardCharsets.UTF_8))
                .forEach(target::add);
    }

    private List<ScoredSemanticCacheEntry> toEntries(
            SemanticCacheQuery query,
            RedisSearchResult result) {
        return result.hits().stream()
                .map(hit -> {
                    Map<String, byte[]> fields = hit.fields();
                    requireEquals(fields, "namespace_hash", query.namespaceHash());
                    requireEquals(
                            fields,
                            "renderer_version",
                            RedisTagValueCodec.encode(query.rendererVersion()));
                    requireEquals(
                            fields,
                            "embedding_space",
                            RedisTagValueCodec.encode(query.embeddingSpace()));
                    String promptHash = utf8(required(fields, "prompt_hash"));
                    double distance = parseDouble(fields, "vector_distance");
                    if (!Double.isFinite(distance)) {
                        throw protocol("vector_distance", null);
                    }
                    float similarity = (float) Math.max(
                            -1.0,
                            Math.min(1.0, 1.0 - distance));
                    Object response = readResponse(required(fields, "response"));
                    Instant createdAt = Instant.ofEpochMilli(parseLong(fields, "created_at"));
                    SemanticCacheCandidate candidate = new SemanticCacheCandidate(
                            promptHash,
                            query.namespace(),
                            query.namespaceHash(),
                            promptHash,
                            query.rendererVersion(),
                            query.embeddingSpace(),
                            response,
                            createdAt);
                    return new ScoredSemanticCacheEntry(candidate, similarity);
                })
                .toList();
    }

    private byte[] required(Map<String, byte[]> fields, String name) {
        byte[] value = fields.get(name);
        if (value == null) {
            throw protocol(name, null);
        }
        return value;
    }

    private void requireEquals(
            Map<String, byte[]> fields,
            String name,
            String expected) {
        if (!expected.equals(utf8(required(fields, name)))) {
            throw protocol(name, null);
        }
    }

    private Object readResponse(byte[] response) {
        try {
            return objectMapper.readValue(response, Object.class);
        } catch (IOException error) {
            throw protocol("response", error);
        }
    }

    private String utf8(byte[] value) {
        return new String(value, StandardCharsets.UTF_8);
    }

    private double parseDouble(Map<String, byte[]> fields, String name) {
        try {
            return Double.parseDouble(utf8(required(fields, name)));
        } catch (NumberFormatException error) {
            throw protocol(name, error);
        }
    }

    private long parseLong(Map<String, byte[]> fields, String name) {
        try {
            return Long.parseLong(utf8(required(fields, name)));
        } catch (NumberFormatException error) {
            throw protocol(name, error);
        }
    }

    private RedisSearchException protocol(String field, Throwable cause) {
        return new RedisSearchException(
                RedisSearchCommand.FT_SEARCH,
                RedisSearchFailure.PROTOCOL,
                cause == null
                        ? new IllegalArgumentException("Invalid Redis Search field: " + field)
                        : cause);
    }

    private <T> Mono<T> timed(String operation, Supplier<Mono<T>> action) {
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return action.get()
                    .doOnSuccess(value -> telemetry.record(
                            operation, "success", elapsed(start)))
                    .doOnError(error -> {
                        if (invalidatesIndexReadiness(error)) {
                            indexManager.markNotReady();
                        }
                        telemetry.record(operation, outcome(error), elapsed(start));
                    });
        });
    }

    private boolean invalidatesIndexReadiness(Throwable error) {
        if (error instanceof SemanticDependencyException) {
            return true;
        }
        if (error instanceof RedisSearchException searchError) {
            return searchError.failure() == RedisSearchFailure.INDEX_NOT_FOUND
                    || searchError.failure() == RedisSearchFailure.COMMAND;
        }
        return error instanceof DataAccessException
                || error instanceof RedisConnectionException;
    }

    private String outcome(Throwable error) {
        if (error instanceof SemanticDependencyException dependencyError) {
            return dependencyError.failure() == SemanticDependencyFailure.TIMEOUT
                    ? "timeout"
                    : "circuit_open";
        }
        if (error instanceof RedisSchemaMismatchException) {
            return "schema_mismatch";
        }
        if (error instanceof RedisSearchException searchError
                && searchError.failure() == RedisSearchFailure.PROTOCOL) {
            return "protocol";
        }
        return "unavailable";
    }

    private Duration elapsed(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }
}
