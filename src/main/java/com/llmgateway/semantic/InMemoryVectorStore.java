package com.llmgateway.semantic;

import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class InMemoryVectorStore implements VectorStore {

    private final Clock clock;
    private final int maxEntriesPerNamespace;
    private final ConcurrentMap<String, List<SemanticCacheEntry>> entries = new ConcurrentHashMap<>();

    @Autowired
    public InMemoryVectorStore(GatewayProperties properties, MeterRegistry meterRegistry) {
        this(
                Clock.systemUTC(),
                properties.getCache().getSemantic().getMaxEntriesPerNamespace(),
                meterRegistry,
                properties.getCache().getSemantic().getNamespaceScope());
    }

    InMemoryVectorStore(Clock clock, int maxEntriesPerNamespace) {
        this(clock, maxEntriesPerNamespace, null, null);
    }

    InMemoryVectorStore(
            Clock clock,
            int maxEntriesPerNamespace,
            MeterRegistry meterRegistry,
            String namespaceScope) {
        this.clock = clock;
        this.maxEntriesPerNamespace = maxEntriesPerNamespace;
        if (meterRegistry != null) {
            Gauge.builder(
                            "gateway.semantic.cache.entries",
                            this,
                            InMemoryVectorStore::liveEntryCount)
                    .description("Live entries in the local semantic vector store")
                    .tag("namespace_scope", namespaceScope)
                    .register(meterRegistry);
        }
    }

    @Override
    public Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query) {
        return Mono.fromSupplier(() -> {
            Instant now = clock.instant();
            List<SemanticCacheEntry> namespaceEntries = entries.get(query.namespace());
            if (namespaceEntries == null) {
                return List.of();
            }
            synchronized (namespaceEntries) {
                removeExpired(namespaceEntries, now);
                return namespaceEntries.stream()
                        .filter(entry -> entry.rendererVersion().equals(query.rendererVersion()))
                        .filter(entry -> entry.embeddingSpace().equals(query.embeddingSpace()))
                        .map(entry -> new ScoredSemanticCacheEntry(
                                new SemanticCacheCandidate(
                                        entry.id(),
                                        entry.namespace(),
                                        entry.namespaceHash(),
                                        entry.promptHash(),
                                        entry.rendererVersion(),
                                        entry.embeddingSpace(),
                                        entry.responseBody(),
                                        entry.createdAt()),
                                LocalLexicalEmbeddingClient.cosine(query.vector(), entry.embedding())))
                        .sorted(Comparator.comparing(ScoredSemanticCacheEntry::similarity).reversed()
                                .thenComparing(result -> result.entry().createdAt()))
                        .limit(query.topK())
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
                removeExpired(namespaceEntries, now);
                namespaceEntries.removeIf(existing -> existing.id().equals(entry.id()));
                namespaceEntries.add(entry);
                namespaceEntries.sort(Comparator.comparing(SemanticCacheEntry::createdAt));
                while (namespaceEntries.size() > maxEntriesPerNamespace) {
                    namespaceEntries.removeFirst();
                }
            }
        });
    }

    private double liveEntryCount() {
        Instant now = clock.instant();
        long total = 0;
        for (List<SemanticCacheEntry> namespaceEntries : entries.values()) {
            synchronized (namespaceEntries) {
                removeExpired(namespaceEntries, now);
                total += namespaceEntries.size();
            }
        }
        return total;
    }

    private void removeExpired(List<SemanticCacheEntry> namespaceEntries, Instant now) {
        namespaceEntries.removeIf(entry -> !entry.expiresAt().isAfter(now));
    }
}
