package com.llmgateway.semantic;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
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

        assertThat(store.search("tenant-a:deepseek-chat", new float[] {1, 0}, 3).block())
                .extracting(result -> result.entry().id())
                .containsExactly("a");
    }

    @Test
    void ignoresExpiredEntries() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100);
        store.upsert(entry("tenant-a:deepseek-chat", "expired", new float[] {1, 0}, NOW.minusSeconds(1))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "fresh", new float[] {1, 0}, NOW.plusSeconds(60))).block();

        assertThat(store.search("tenant-a:deepseek-chat", new float[] {1, 0}, 3).block())
                .extracting(result -> result.entry().id())
                .containsExactly("fresh");
    }

    @Test
    void returnsTopKByDescendingSimilarity() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100);
        store.upsert(entry("tenant-a:deepseek-chat", "low", new float[] {0, 1}, NOW.plusSeconds(60))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "high", new float[] {1, 0}, NOW.plusSeconds(60))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "medium", new float[] {0.7f, 0.7f}, NOW.plusSeconds(60))).block();

        assertThat(store.search("tenant-a:deepseek-chat", new float[] {1, 0}, 2).block())
                .extracting(result -> result.entry().id())
                .containsExactly("high", "medium");
    }

    @Test
    void enforcesMaxEntriesPerNamespace() {
        InMemoryVectorStore store = new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 2);
        store.upsert(entry("tenant-a:deepseek-chat", "oldest", new float[] {1, 0}, NOW.plusSeconds(60), NOW)).block();
        store.upsert(entry("tenant-a:deepseek-chat", "middle", new float[] {1, 0}, NOW.plusSeconds(60), NOW.plusSeconds(1))).block();
        store.upsert(entry("tenant-a:deepseek-chat", "newest", new float[] {1, 0}, NOW.plusSeconds(60), NOW.plusSeconds(2))).block();

        assertThat(store.search("tenant-a:deepseek-chat", new float[] {1, 0}, 10).block())
                .extracting(result -> result.entry().id())
                .containsExactly("middle", "newest");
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
                "tenant-a",
                "deepseek-chat",
                "prompt-hash",
                "chat-v1",
                "local-lexical-v1",
                embedding,
                Map.of("id", id),
                createdAt,
                expiresAt);
    }
}
