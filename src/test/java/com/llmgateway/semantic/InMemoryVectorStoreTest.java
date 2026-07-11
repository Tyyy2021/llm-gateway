package com.llmgateway.semantic;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class InMemoryVectorStoreTest {

    private static final Instant NOW = Instant.parse("2026-07-06T08:00:00Z");

    @Test
    void searchesOnlyWithinNamespace() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100);
        store.upsert(entry("tenant-a:deepseek-chat", "a", new float[] {1, 0}, NOW.plusSeconds(60))).block();
        store.upsert(entry("tenant-b:deepseek-chat", "b", new float[] {1, 0}, NOW.plusSeconds(60))).block();

        assertThat(store.search(query("tenant-a:deepseek-chat", new float[] {1, 0}, 3)).block())
                .extracting(result -> result.entry().id())
                .containsExactly("a");
    }

    @Test
    void ignoresExpiredEntries() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100);
        store.upsert(entry("tenant-a:deepseek-chat", "expired", new float[] {1, 0}, NOW.minusSeconds(1))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "fresh", new float[] {1, 0}, NOW.plusSeconds(60))).block();

        assertThat(store.search(query("tenant-a:deepseek-chat", new float[] {1, 0}, 3)).block())
                .extracting(result -> result.entry().id())
                .containsExactly("fresh");
    }

    @Test
    void returnsTopKByDescendingSimilarity() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100);
        store.upsert(entry("tenant-a:deepseek-chat", "low", new float[] {0, 1}, NOW.plusSeconds(60))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "high", new float[] {1, 0}, NOW.plusSeconds(60))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "medium", new float[] {0.7f, 0.7f}, NOW.plusSeconds(60))).block();

        assertThat(store.search(query("tenant-a:deepseek-chat", new float[] {1, 0}, 2)).block())
                .extracting(result -> result.entry().id())
                .containsExactly("high", "medium");
    }

    @Test
    void enforcesMaxEntriesPerNamespace() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 2);
        store.upsert(entry("tenant-a:deepseek-chat", "oldest", new float[] {1, 0}, NOW.plusSeconds(60), NOW)).block();
        store.upsert(entry("tenant-a:deepseek-chat", "middle", new float[] {1, 0}, NOW.plusSeconds(60), NOW.plusSeconds(1))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "newest", new float[] {1, 0}, NOW.plusSeconds(60), NOW.plusSeconds(2))).block();

        assertThat(store.search(query("tenant-a:deepseek-chat", new float[] {1, 0}, 10)).block())
                .extracting(result -> result.entry().id())
                .containsExactly("middle", "newest");
    }

    @Test
    void filtersRendererAndEmbeddingSpaceWithinTheSameNamespace() {
        InMemoryVectorStore store = new InMemoryVectorStore(
                Clock.fixed(NOW, ZoneOffset.UTC), 100);
        String namespace = "tenant-a:deepseek-chat";
        String namespaceHash = "a".repeat(64);
        store.upsert(new SemanticCacheEntry(
                "wrong-renderer",
                namespace,
                namespaceHash,
                "b".repeat(64),
                "chat-v2",
                "local-lexical-v1-256-v1",
                new float[]{1, 0},
                Map.of("id", "wrong-renderer"),
                NOW,
                NOW.plusSeconds(60))).block();
        store.upsert(new SemanticCacheEntry(
                "wrong-space",
                namespace,
                namespaceHash,
                "c".repeat(64),
                CanonicalPromptRenderer.VERSION,
                "other-space",
                new float[]{1, 0},
                Map.of("id", "wrong-space"),
                NOW,
                NOW.plusSeconds(60))).block();

        List<ScoredSemanticCacheEntry> results = store.search(new SemanticCacheQuery(
                namespace,
                namespaceHash,
                CanonicalPromptRenderer.VERSION,
                "local-lexical-v1-256-v1",
                new float[]{1, 0},
                3)).block();

        assertThat(results).isEmpty();
    }

    @Test
    void filtersMismatchedNamespaceHashWithinTheSameNamespace() {
        InMemoryVectorStore store = new InMemoryVectorStore(
                Clock.fixed(NOW, ZoneOffset.UTC), 100);
        String namespace = "tenant-a:deepseek-chat";
        store.upsert(new SemanticCacheEntry(
                "wrong-hash",
                namespace,
                "a".repeat(64),
                "b".repeat(64),
                CanonicalPromptRenderer.VERSION,
                "local-lexical-v1-256-v1",
                new float[]{1, 0},
                Map.of("id", "wrong-hash"),
                NOW,
                NOW.plusSeconds(60))).block();

        List<ScoredSemanticCacheEntry> results = store.search(new SemanticCacheQuery(
                namespace,
                "c".repeat(64),
                CanonicalPromptRenderer.VERSION,
                "local-lexical-v1-256-v1",
                new float[]{1, 0},
                3)).block();

        assertThat(results).isEmpty();
    }

    @Test
    void entryGaugeTracksReplacementCapacityAndExpiry() {
        MutableClock clock = new MutableClock(NOW);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        InMemoryVectorStore store = new InMemoryVectorStore(
                clock,
                2,
                meterRegistry,
                "tenant");

        store.upsert(entry("tenant-a:deepseek-chat", "a", new float[] {1, 0}, NOW.plusSeconds(10))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "b", new float[] {1, 0}, NOW.plusSeconds(10))).block();
        assertThat(meterRegistry.get("gateway.semantic.cache.entries")
                .tag("namespace_scope", "tenant")
                .gauge()
                .value()).isEqualTo(2.0);

        store.upsert(entry("tenant-a:deepseek-chat", "b", new float[] {0, 1}, NOW.plusSeconds(10))).block();
        store.upsert(entry(
                "tenant-a:deepseek-chat",
                "c",
                new float[] {1, 0},
                NOW.plusSeconds(10),
                NOW.plusSeconds(1))).block();
        assertThat(meterRegistry.get("gateway.semantic.cache.entries").gauge().value()).isEqualTo(2.0);

        clock.advanceSeconds(11);
        assertThat(meterRegistry.get("gateway.semantic.cache.entries").gauge().value()).isZero();
    }

    private SemanticCacheEntry entry(String namespace, String id, float[] embedding, Instant expiresAt) {
        return entry(namespace, id, embedding, expiresAt, NOW);
    }

    private SemanticCacheEntry entry(
            String namespace,
            String id,
            float[] embedding,
            Instant expiresAt,
            Instant createdAt) {
        return new SemanticCacheEntry(
                id,
                namespace,
                "namespace-hash",
                "prompt-hash",
                CanonicalPromptRenderer.VERSION,
                "local-lexical-v1-256-v1",
                embedding,
                Map.of("id", id),
                createdAt,
                expiresAt);
    }

    private SemanticCacheQuery query(String namespace, float[] vector, int topK) {
        return new SemanticCacheQuery(
                namespace,
                "namespace-hash",
                CanonicalPromptRenderer.VERSION,
                "local-lexical-v1-256-v1",
                vector,
                topK);
    }

    private static final class MutableClock extends Clock {
        private Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        void advanceSeconds(long seconds) {
            instant = instant.plusSeconds(seconds);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
