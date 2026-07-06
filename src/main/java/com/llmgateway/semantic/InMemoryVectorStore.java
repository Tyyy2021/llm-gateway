package com.llmgateway.semantic;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class InMemoryVectorStore implements VectorStore {

    private final Clock clock;
    private final int maxEntriesPerNamespace;
    private final ConcurrentMap<String, List<SemanticCacheEntry>> entries = new ConcurrentHashMap<>();

    public InMemoryVectorStore() {
        this(Clock.systemUTC(), 10_000);
    }

    public InMemoryVectorStore(Clock clock, int maxEntriesPerNamespace) {
        this.clock = clock;
        this.maxEntriesPerNamespace = maxEntriesPerNamespace;
    }

    @Override
    public Mono<List<ScoredSemanticCacheEntry>> search(String namespace, float[] vector, int topK) {
        return Mono.fromSupplier(() -> {
            Instant now = clock.instant();
            List<SemanticCacheEntry> namespaceEntries = entries.computeIfAbsent(namespace, ignored -> new ArrayList<>());
            synchronized (namespaceEntries) {
                namespaceEntries.removeIf(entry -> !entry.expiresAt().isAfter(now));
                return namespaceEntries.stream()
                        .map(entry -> new ScoredSemanticCacheEntry(
                                entry,
                                LocalLexicalEmbeddingClient.cosine(vector, entry.embedding())))
                        .sorted(Comparator.comparing(ScoredSemanticCacheEntry::similarity).reversed()
                                .thenComparing(result -> result.entry().createdAt()))
                        .limit(Math.max(topK, 0))
                        .toList();
            }
        });
    }

    @Override
    public Mono<Void> upsert(SemanticCacheEntry entry) {
        return Mono.fromRunnable(() -> {
            Instant now = clock.instant();
            List<SemanticCacheEntry> namespaceEntries = entries.computeIfAbsent(entry.namespace(), ignored -> new ArrayList<>());
            synchronized (namespaceEntries) {
                namespaceEntries.removeIf(existing -> !existing.expiresAt().isAfter(now)
                        || existing.id().equals(entry.id()));
                namespaceEntries.add(entry);
                namespaceEntries.sort(Comparator.comparing(SemanticCacheEntry::createdAt));
                while (namespaceEntries.size() > maxEntriesPerNamespace) {
                    namespaceEntries.removeFirst();
                }
            }
        });
    }
}
