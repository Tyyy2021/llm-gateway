# Semantic Cache S1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the deterministic semantic-cache core layer for M3-S1 without changing the live gateway request path.

**Architecture:** Add a focused `com.llmgateway.semantic` package with stable prompt rendering, a local lexical embedding port implementation, in-memory vector search, and small immutable data records. Add semantic cache configuration under `GatewayProperties.Cache` with disabled-by-default settings. Keep pipeline integration, telemetry, and real vector/embedding adapters out of this phase.

**Tech Stack:** Java 21, Spring Boot configuration properties, Reactor `Mono`, JUnit 5, AssertJ.

---

## File Structure

- Create `src/main/java/com/llmgateway/semantic/RenderedPrompt.java`
  - Immutable rendered prompt record: `version`, `text`, `hash`.
- Create `src/main/java/com/llmgateway/semantic/CanonicalPromptRenderer.java`
  - Renders `ChatRequest` into a stable output-affecting text representation.
- Create `src/main/java/com/llmgateway/semantic/EmbeddingClient.java`
  - Port for embedding generation: `Mono<float[]> embed(String model, String input)`.
- Create `src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java`
  - Deterministic local embedding implementation.
- Create `src/main/java/com/llmgateway/semantic/SemanticCacheEntry.java`
  - Immutable vector entry record.
- Create `src/main/java/com/llmgateway/semantic/ScoredSemanticCacheEntry.java`
  - Immutable search result record.
- Create `src/main/java/com/llmgateway/semantic/VectorStore.java`
  - Port for `search` and `upsert`.
- Create `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java`
  - Namespace-isolated in-memory vector store with TTL cleanup and capacity enforcement.
- Modify `src/main/java/com/llmgateway/config/GatewayProperties.java`
  - Add `Cache.semantic` settings. Default semantic cache disabled.
- Create `src/test/java/com/llmgateway/semantic/CanonicalPromptRendererTest.java`
- Create `src/test/java/com/llmgateway/semantic/LocalLexicalEmbeddingClientTest.java`
- Create `src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java`
- Create `src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java`

---

### Task 1: Canonical Prompt Renderer

**Files:**
- Create: `src/test/java/com/llmgateway/semantic/CanonicalPromptRendererTest.java`
- Create: `src/main/java/com/llmgateway/semantic/RenderedPrompt.java`
- Create: `src/main/java/com/llmgateway/semantic/CanonicalPromptRenderer.java`

- [ ] **Step 1: Write the failing renderer tests**

Create `src/test/java/com/llmgateway/semantic/CanonicalPromptRendererTest.java` with tests covering transport-field exclusion and output-field inclusion:

```java
package com.llmgateway.semantic;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CanonicalPromptRendererTest {

    private final CanonicalPromptRenderer renderer = new CanonicalPromptRenderer(new ObjectMapper());

    @Test
    void ignoresTransportAndNoiseFields() {
        ChatRequest first = request("Explain gateway cache.");
        first.setStream(Boolean.TRUE);
        first.setStreamOptions(Map.of("include_usage", true));
        first.putExtra("user", "user-a");
        first.putExtra("request_id", "req-a");
        first.putExtra("client_timestamp", "2026-07-06T12:00:00Z");

        ChatRequest second = request("Explain gateway cache.");
        second.putExtra("user", "user-b");
        second.putExtra("request_id", "req-b");
        second.putExtra("client_timestamp", "2026-07-06T12:00:01Z");

        assertThat(renderer.render(first)).isEqualTo(renderer.render(second));
    }

    @Test
    void changesWhenPromptChanges() {
        ChatRequest first = request("Explain gateway cache.");
        ChatRequest second = request("Explain gateway rate limiting.");

        assertThat(renderer.render(first).hash()).isNotEqualTo(renderer.render(second).hash());
    }

    @Test
    void includesOutputAffectingExtraFields() {
        ChatRequest first = request("Explain gateway cache.");
        first.putExtra("seed", 1);

        ChatRequest second = request("Explain gateway cache.");
        second.putExtra("seed", 2);

        assertThat(renderer.render(first).hash()).isNotEqualTo(renderer.render(second).hash());
    }

    @Test
    void exposesStableRendererVersion() {
        RenderedPrompt rendered = renderer.render(request("Explain gateway cache."));

        assertThat(rendered.version()).isEqualTo("chat-v1");
        assertThat(rendered.text()).contains("model=deepseek-chat");
        assertThat(rendered.hash()).hasSize(64);
    }

    private ChatRequest request(String content) {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent(content);

        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setTemperature(0.2);
        request.setTopP(0.2);
        request.setMaxTokens(512);
        request.setMessages(new ArrayList<>(List.of(message)));
        return request;
    }
}
```

- [ ] **Step 2: Run renderer tests to verify RED**

Run:

```bash
mvn -Dtest=CanonicalPromptRendererTest test
```

Expected: compilation fails because `CanonicalPromptRenderer` and `RenderedPrompt` do not exist.

- [ ] **Step 3: Implement renderer records and class**

Create `RenderedPrompt`:

```java
package com.llmgateway.semantic;

public record RenderedPrompt(String version, String text, String hash) {
}
```

Create `CanonicalPromptRenderer`:

```java
package com.llmgateway.semantic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.TreeMap;
import java.util.HexFormat;
import org.springframework.stereotype.Component;

@Component
public class CanonicalPromptRenderer {

    public static final String VERSION = "chat-v1";

    private static final List<String> OUTPUT_AFFECTING_EXTRA_FIELDS = List.of(
            "response_format",
            "seed",
            "stop",
            "presence_penalty",
            "frequency_penalty",
            "logit_bias");

    private final ObjectMapper canonicalMapper;

    public CanonicalPromptRenderer(ObjectMapper objectMapper) {
        this.canonicalMapper = objectMapper.copy()
                .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
    }

    public RenderedPrompt render(ChatRequest request) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("version", VERSION);
        view.put("model", request.getModel());
        view.put("messages", messages(request.getMessages()));
        putIfPresent(view, "max_tokens", request.getMaxTokens());
        putIfPresent(view, "temperature", request.getTemperature());
        putIfPresent(view, "top_p", request.getTopP());
        putIfPresent(view, "n", request.getN());
        putIfPresent(view, "tools", request.getTools());
        putIfPresent(view, "tool_choice", request.getToolChoice());
        for (String field : OUTPUT_AFFECTING_EXTRA_FIELDS) {
            if (request.getExtra().containsKey(field)) {
                view.put(field, request.getExtra().get(field));
            }
        }
        String text = toCanonicalJson(view);
        return new RenderedPrompt(VERSION, text, sha256(text));
    }

    private List<Map<String, Object>> messages(List<ChatMessage> messages) {
        return messages.stream()
                .map(message -> {
                    Map<String, Object> view = new LinkedHashMap<>();
                    view.put("role", message.getRole());
                    view.put("content", message.getContent());
                    return view;
                })
                .toList();
    }

    private void putIfPresent(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    private String toCanonicalJson(Map<String, Object> view) {
        try {
            return canonicalMapper.writeValueAsString(sortRecursively(view));
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to render canonical prompt", ex);
        }
    }

    private Object sortRecursively(Object value) {
        if (value instanceof Map<?, ?> map) {
            SequencedMap<String, Object> sorted = new TreeMap<>();
            map.forEach((key, nested) -> sorted.put(String.valueOf(key), sortRecursively(nested)));
            return sorted;
        }
        if (value instanceof List<?> list) {
            return list.stream().map(this::sortRecursively).toList();
        }
        return value;
    }

    private String sha256(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
```

- [ ] **Step 4: Run renderer tests to verify GREEN**

Run:

```bash
mvn -Dtest=CanonicalPromptRendererTest test
```

Expected: `Tests run: 4, Failures: 0, Errors: 0`.

---

### Task 2: Local Lexical Embedding

**Files:**
- Create: `src/test/java/com/llmgateway/semantic/LocalLexicalEmbeddingClientTest.java`
- Create: `src/main/java/com/llmgateway/semantic/EmbeddingClient.java`
- Create: `src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java`

- [ ] **Step 1: Write the failing embedding tests**

Create `LocalLexicalEmbeddingClientTest`:

```java
package com.llmgateway.semantic;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LocalLexicalEmbeddingClientTest {

    private final LocalLexicalEmbeddingClient client = new LocalLexicalEmbeddingClient();

    @Test
    void returnsDeterministicNormalizedVectors() {
        float[] first = client.embed("local-lexical-v1", "cache cache gateway").block();
        float[] second = client.embed("local-lexical-v1", "cache cache gateway").block();

        assertThat(first).containsExactly(second);
        assertThat(norm(first)).isBetween(0.999f, 1.001f);
    }

    @Test
    void similarTextsScoreHigherThanUnrelatedTexts() {
        float[] base = client.embed("local-lexical-v1", "gateway exact cache saves cost").block();
        float[] similar = client.embed("local-lexical-v1", "gateway semantic cache saves cost").block();
        float[] unrelated = client.embed("local-lexical-v1", "weather forecast tomorrow rain").block();

        assertThat(LocalLexicalEmbeddingClient.cosine(base, similar))
                .isGreaterThan(LocalLexicalEmbeddingClient.cosine(base, unrelated));
    }

    @Test
    void blankInputReturnsZeroVector() {
        float[] vector = client.embed("local-lexical-v1", "   ").block();

        assertThat(vector).hasSize(LocalLexicalEmbeddingClient.DEFAULT_DIMENSIONS);
        assertThat(norm(vector)).isEqualTo(0.0f);
    }

    private float norm(float[] vector) {
        double sum = 0;
        for (float value : vector) {
            sum += value * value;
        }
        return (float) Math.sqrt(sum);
    }
}
```

- [ ] **Step 2: Run embedding tests to verify RED**

Run:

```bash
mvn -Dtest=LocalLexicalEmbeddingClientTest test
```

Expected: compilation fails because `LocalLexicalEmbeddingClient` and `EmbeddingClient` do not exist.

- [ ] **Step 3: Implement embedding port and local implementation**

Create `EmbeddingClient`:

```java
package com.llmgateway.semantic;

import reactor.core.publisher.Mono;

public interface EmbeddingClient {
    Mono<float[]> embed(String model, String input);
}
```

Create `LocalLexicalEmbeddingClient`:

```java
package com.llmgateway.semantic;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class LocalLexicalEmbeddingClient implements EmbeddingClient {

    public static final int DEFAULT_DIMENSIONS = 256;

    private static final Pattern SPLIT_PATTERN = Pattern.compile("[^\\p{IsAlphabetic}\\p{IsDigit}]+");

    private final int dimensions;

    public LocalLexicalEmbeddingClient() {
        this(DEFAULT_DIMENSIONS);
    }

    public LocalLexicalEmbeddingClient(int dimensions) {
        this.dimensions = dimensions;
    }

    @Override
    public Mono<float[]> embed(String model, String input) {
        return Mono.fromSupplier(() -> embed(input));
    }

    private float[] embed(String input) {
        float[] vector = new float[dimensions];
        if (input == null || input.isBlank()) {
            return vector;
        }
        for (String token : SPLIT_PATTERN.split(input.toLowerCase(Locale.ROOT))) {
            if (token.isBlank()) {
                continue;
            }
            int index = Math.floorMod(stableHash(token), dimensions);
            vector[index] += 1.0f;
        }
        normalize(vector);
        return vector;
    }

    public static float cosine(float[] left, float[] right) {
        double dot = 0;
        double leftNorm = 0;
        double rightNorm = 0;
        int dimensions = Math.min(left.length, right.length);
        for (int i = 0; i < dimensions; i++) {
            dot += left[i] * right[i];
            leftNorm += left[i] * left[i];
            rightNorm += right[i] * right[i];
        }
        if (leftNorm == 0 || rightNorm == 0) {
            return 0.0f;
        }
        return (float) (dot / (Math.sqrt(leftNorm) * Math.sqrt(rightNorm)));
    }

    private void normalize(float[] vector) {
        double sum = 0;
        for (float value : vector) {
            sum += value * value;
        }
        if (sum == 0) {
            return;
        }
        float norm = (float) Math.sqrt(sum);
        for (int i = 0; i < vector.length; i++) {
            vector[i] = vector[i] / norm;
        }
    }

    private int stableHash(String token) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(token.getBytes(StandardCharsets.UTF_8));
            return Integer.parseUnsignedInt(HexFormat.of().formatHex(hash, 0, 4), 16);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
```

- [ ] **Step 4: Run embedding tests to verify GREEN**

Run:

```bash
mvn -Dtest=LocalLexicalEmbeddingClientTest test
```

Expected: `Tests run: 3, Failures: 0, Errors: 0`.

---

### Task 3: In-Memory Vector Store

**Files:**
- Create: `src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticCacheEntry.java`
- Create: `src/main/java/com/llmgateway/semantic/ScoredSemanticCacheEntry.java`
- Create: `src/main/java/com/llmgateway/semantic/VectorStore.java`
- Create: `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java`

- [ ] **Step 1: Write the failing vector store tests**

Create `InMemoryVectorStoreTest`:

```java
package com.llmgateway.semantic;

import java.time.Clock;
import java.time.Duration;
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
```

- [ ] **Step 2: Run vector store tests to verify RED**

Run:

```bash
mvn -Dtest=InMemoryVectorStoreTest test
```

Expected: compilation fails because the vector store types do not exist.

- [ ] **Step 3: Implement vector store types**

Create `SemanticCacheEntry`:

```java
package com.llmgateway.semantic;

import java.time.Instant;

public record SemanticCacheEntry(
        String id,
        String namespace,
        String tenant,
        String model,
        String promptHash,
        String rendererVersion,
        String embeddingModel,
        float[] embedding,
        Object responseBody,
        Instant createdAt,
        Instant expiresAt) {
}
```

Create `ScoredSemanticCacheEntry`:

```java
package com.llmgateway.semantic;

public record ScoredSemanticCacheEntry(SemanticCacheEntry entry, float similarity) {
}
```

Create `VectorStore`:

```java
package com.llmgateway.semantic;

import java.util.List;
import reactor.core.publisher.Mono;

public interface VectorStore {
    Mono<List<ScoredSemanticCacheEntry>> search(String namespace, float[] vector, int topK);

    Mono<Void> upsert(SemanticCacheEntry entry);
}
```

Create `InMemoryVectorStore`:

```java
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
```

- [ ] **Step 4: Run vector store tests to verify GREEN**

Run:

```bash
mvn -Dtest=InMemoryVectorStoreTest test
```

Expected: `Tests run: 4, Failures: 0, Errors: 0`.

---

### Task 4: Semantic Cache Configuration

**Files:**
- Create: `src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java`
- Modify: `src/main/java/com/llmgateway/config/GatewayProperties.java`

- [ ] **Step 1: Write the failing config tests**

Create `GatewayPropertiesSemanticCacheTest`:

```java
package com.llmgateway.config;

import java.time.Duration;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayPropertiesSemanticCacheTest {

    @Test
    void semanticCacheDefaultsAreConservative() {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();

        assertThat(semantic.isEnabled()).isFalse();
        assertThat(semantic.getTtl()).isEqualTo(Duration.ofMinutes(30));
        assertThat(semantic.getThreshold()).isEqualTo(0.95);
        assertThat(semantic.getTopK()).isEqualTo(3);
        assertThat(semantic.getMaxEntriesPerNamespace()).isEqualTo(10_000);
        assertThat(semantic.getNamespaceScope()).isEqualTo("tenant");
        assertThat(semantic.getOnlyWhenTemperatureBelow()).isEqualTo(0.3);
        assertThat(semantic.getOnlyWhenTopPBelow()).isEqualTo(0.3);
        assertThat(semantic.isAllowMissingTemperature()).isFalse();
        assertThat(semantic.getEmbedding().getType()).isEqualTo("local-lexical");
        assertThat(semantic.getEmbedding().getModel()).isEqualTo("local-lexical-v1");
        assertThat(semantic.getEmbedding().getTimeout()).isEqualTo(Duration.ofMillis(300));
        assertThat(semantic.getVectorStore().getType()).isEqualTo("in-memory");
    }
}
```

- [ ] **Step 2: Run config tests to verify RED**

Run:

```bash
mvn -Dtest=GatewayPropertiesSemanticCacheTest test
```

Expected: compilation fails because `GatewayProperties.Cache#getSemantic` and nested semantic config types do not exist.

- [ ] **Step 3: Add semantic cache config classes**

Modify `GatewayProperties.Cache` to include:

```java
@Valid
private Semantic semantic = new Semantic();

public Semantic getSemantic() {
    return semantic;
}

public void setSemantic(Semantic semantic) {
    this.semantic = semantic;
}
```

Add nested classes to `GatewayProperties`:

```java
public static class Semantic {
    private boolean enabled = false;
    private Duration ttl = Duration.ofMinutes(30);
    private double threshold = 0.95;
    private int topK = 3;
    private int maxEntriesPerNamespace = 10_000;
    private String namespaceScope = "tenant";
    private double onlyWhenTemperatureBelow = 0.3;
    private double onlyWhenTopPBelow = 0.3;
    private boolean allowMissingTemperature = false;

    @Valid
    private SemanticEmbedding embedding = new SemanticEmbedding();

    @Valid
    private SemanticVectorStore vectorStore = new SemanticVectorStore();

    // Add standard getters and setters for every field.
}

public static class SemanticEmbedding {
    private String type = "local-lexical";
    private String model = "local-lexical-v1";
    private Duration timeout = Duration.ofMillis(300);

    // Add standard getters and setters.
}

public static class SemanticVectorStore {
    private String type = "in-memory";

    // Add standard getter and setter.
}
```

- [ ] **Step 4: Run config tests to verify GREEN**

Run:

```bash
mvn -Dtest=GatewayPropertiesSemanticCacheTest test
```

Expected: `Tests run: 1, Failures: 0, Errors: 0`.

---

### Task 5: Full Verification And S1 Commit

**Files:**
- Verify all files created or modified in Tasks 1-4.

- [ ] **Step 1: Run focused S1 test suite**

Run:

```bash
mvn -Dtest=CanonicalPromptRendererTest,LocalLexicalEmbeddingClientTest,InMemoryVectorStoreTest,GatewayPropertiesSemanticCacheTest test
```

Expected: all S1 tests pass with 0 failures and 0 errors.

- [ ] **Step 2: Run full regression suite**

Run:

```bash
mvn test
```

Expected: all existing and new tests pass with 0 failures and 0 errors.

- [ ] **Step 3: Check git diff hygiene**

Run:

```bash
git diff --check
git status --short
```

Expected: `git diff --check` exits 0. `git status --short` shows only semantic S1 source, tests, and this plan file.

- [ ] **Step 4: Commit S1 implementation**

Run:

```bash
git add docs/superpowers/plans/2026-07-06-semantic-cache-s1.md \
  src/main/java/com/llmgateway/config/GatewayProperties.java \
  src/main/java/com/llmgateway/semantic \
  src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java \
  src/test/java/com/llmgateway/semantic
git commit -m "feat: add semantic cache core"
```

Expected: one commit on branch `codex/semantic-cache-s1` containing only M3-S1 implementation and tests.

---

## Self-Review

- Spec coverage: S1 renderer, local embedding, vector store, config defaults, namespace/TTL/capacity tests are covered. S2-S5 are intentionally excluded from implementation tasks.
- Placeholder scan: This plan contains no `TBD`, no deferred code paths, and no unspecified test names.
- Type consistency: `RenderedPrompt`, `EmbeddingClient`, `LocalLexicalEmbeddingClient`, `SemanticCacheEntry`, `ScoredSemanticCacheEntry`, `VectorStore`, and `InMemoryVectorStore` are defined before use in later tasks.
