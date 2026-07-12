# 语义缓存 S5A Embedding 适配器 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在保留本地确定性适配器的同时，实现生产级 OpenAI-Compatible Embedding、独立容错与成本指标，并保证一次语义未命中请求只生成一次向量。

**Architecture:** 先把 `EmbeddingClient` 从裸 `float[]` 升级为带 Usage 的不可变结果，再引入条件化 Adapter 配置和启动校验。真实 HTTP 客户端通过 WebClient、独立 Circuit Breaker 和低基数指标访问百炼；`DefaultSemanticCache` 将查询向量保存为请求级 Probe，Provider 成功后直接复用该向量写回当前 `VectorStore`。

**Tech Stack:** Java 21、Spring Boot 3.3.13、WebFlux/Reactor、Resilience4j 2.2.0、Micrometer、JUnit 5、AssertJ、Reactor Test、Reactor Netty 测试服务器、Maven。

## Global Constraints

- 默认 `gateway.cache.semantic.enabled=false` 行为保持不变。
- 默认 Adapter 继续是 `local-lexical` 与 `in-memory`，离线测试不需要 API Key。
- 真实 Embedding 首个 Profile 使用百炼 `text-embedding-v4`，但实现必须保持 OpenAI-Compatible。
- 单请求最多调用一次 Embedding；Probe 缺失或不兼容时跳过写回，不再次请求 Embedding。
- Embedding 默认超时为 1 秒，不做请求内重试。
- Embedding Circuit Breaker 默认：50% Failure Rate、20 Sliding Window、10 Minimum Calls、30 秒 Open Wait、3 Half-Open Calls。
- 不记录 API Key、Authorization Header、提示词、向量或供应商错误正文。
- Embedding 原生价格与 ISO 4217 Currency 必须成对配置；S5A 不把 CNY 成本混入现有 USD Provider 成本。
- 所有生产代码变更遵循 TDD：先写失败测试，再写最小实现。
- 每个任务只提交本任务列出的文件，不夹带 `.env`、报告原始数据或无关格式化。
- S5 首版不引入 Reranker；只有困难负样本评测无法满足验收门槛时，才另行设计 S5.2。
- 设计依据：`docs/superpowers/specs/2026-07-11-semantic-cache-s5-production-adapters-design.md`。

## File Structure

### 新增生产文件

- `src/main/java/com/llmgateway/semantic/EmbeddingResult.java`：不可变向量与 Usage 结果。
- `src/main/java/com/llmgateway/semantic/SemanticCacheProbe.java`：请求内可复用的规范化 Prompt 与向量上下文。
- `src/main/java/com/llmgateway/semantic/SemanticCacheQuery.java`：传给 VectorStore 的完整隔离查询条件。
- `src/main/java/com/llmgateway/semantic/SemanticCacheCandidate.java`：查询命中的最小缓存文档，不携带存储向量。
- `src/main/java/com/llmgateway/semantic/EmbeddingErrorCategory.java`：稳定错误分类。
- `src/main/java/com/llmgateway/semantic/EmbeddingClientException.java`：不包含敏感正文的 Embedding 异常。
- `src/main/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClient.java`：真实 `/embeddings` HTTP 适配器。
- `src/main/java/com/llmgateway/semantic/SemanticDependency.java`：Embedding/Vector Store 依赖枚举。
- `src/main/java/com/llmgateway/semantic/SemanticDependencyFailure.java`：语义依赖超时与熔断打开分类。
- `src/main/java/com/llmgateway/semantic/SemanticDependencyException.java`：不绑定具体适配器的依赖异常。
- `src/main/java/com/llmgateway/semantic/SemanticDependencyGuard.java`：独立超时和 Circuit Breaker。
- `src/main/java/com/llmgateway/semantic/SemanticEmbeddingTelemetry.java`：Embedding 请求、延迟、Token 和原生成本指标。
- `src/main/java/com/llmgateway/config/SemanticAdapterConfiguration.java`：按配置选择唯一 Adapter Bean。
- `src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java`：启动期条件校验。

### 修改生产文件

- `src/main/java/com/llmgateway/config/GatewayProperties.java`：增加 Embedding、语义依赖熔断与价格配置。
- `src/main/java/com/llmgateway/semantic/EmbeddingClient.java`：返回 `EmbeddingResult`。
- `src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java`：返回本地 `EmbeddingResult`，移除组件扫描。
- `src/main/java/com/llmgateway/semantic/VectorStore.java`：接受 `SemanticCacheQuery`。
- `src/main/java/com/llmgateway/semantic/SemanticCacheEntry.java`：增加 Namespace Hash 与 Embedding Space，收紧不可变性。
- `src/main/java/com/llmgateway/semantic/ScoredSemanticCacheEntry.java`：改为包装不含向量的 `SemanticCacheCandidate`。
- `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java`：按 Query 过滤，移除组件扫描。
- `src/main/java/com/llmgateway/semantic/SemanticCacheNamespace.java`：增加稳定 SHA-256 Namespace Hash。
- `src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java`：创建/复用 Probe，不重复生成向量。
- `src/main/java/com/llmgateway/pipeline/GatewayContext.java`：保存请求级 Probe。

### 新增或修改测试文件

- `src/test/java/com/llmgateway/semantic/EmbeddingResultTest.java`
- `src/test/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClientTest.java`
- `src/test/java/com/llmgateway/semantic/SemanticDependencyGuardTest.java`
- `src/test/java/com/llmgateway/semantic/SemanticEmbeddingTelemetryTest.java`
- `src/test/java/com/llmgateway/config/SemanticCacheConfigurationValidatorTest.java`
- `src/test/java/com/llmgateway/config/SemanticAdapterConfigurationTest.java`
- `src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java`
- `src/test/java/com/llmgateway/semantic/LocalLexicalEmbeddingClientTest.java`
- `src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java`
- `src/test/java/com/llmgateway/semantic/SemanticCacheNamespaceTest.java`
- `src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java`
- `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`

---

### Task 1: 升级语义缓存值对象契约

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/EmbeddingResult.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticCacheProbe.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticCacheQuery.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticCacheCandidate.java`
- Create: `src/test/java/com/llmgateway/semantic/EmbeddingResultTest.java`
- Modify: `src/main/java/com/llmgateway/semantic/EmbeddingClient.java:5-8`
- Modify: `src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java:29-32`
- Modify: `src/main/java/com/llmgateway/semantic/VectorStore.java:6-10`
- Modify: `src/main/java/com/llmgateway/semantic/SemanticCacheEntry.java:5-17`
- Modify: `src/main/java/com/llmgateway/semantic/ScoredSemanticCacheEntry.java:1-4`
- Modify: `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java:55-89`
- Modify: `src/main/java/com/llmgateway/semantic/SemanticCacheNamespace.java:7-14`
- Modify: `src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java:103-139`
- Modify: `src/test/java/com/llmgateway/semantic/LocalLexicalEmbeddingClientTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java`
- Create: `src/test/java/com/llmgateway/semantic/SemanticCacheNamespaceTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java`

**Interfaces:**
- Consumes: `RenderedPrompt`,现有 `SemanticCacheEntry`、`ScoredSemanticCacheEntry` 和本地余弦算法。
- Produces: `Mono<EmbeddingResult> EmbeddingClient.embed(String model, String input)`；`Mono<List<ScoredSemanticCacheEntry>> VectorStore.search(SemanticCacheQuery query)`。

- [ ] **Step 1: Write failing immutability and local-result tests**

在 `EmbeddingResultTest` 写出以下行为：

```java
@Test
void protectsVectorFromCallerMutation() {
    float[] source = {0.1f, 0.2f};
    EmbeddingResult result = new EmbeddingResult(source, "local", "local-v1", 2, null);

    source[0] = 9.0f;
    float[] returned = result.vector();
    returned[1] = 8.0f;

    assertThat(result.vector()).containsExactly(0.1f, 0.2f);
}

@Test
void rejectsDimensionMismatch() {
    assertThatThrownBy(() -> new EmbeddingResult(
            new float[]{1.0f}, "local", "local-v1", 2, null))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dimensions");
}
```

在 `LocalLexicalEmbeddingClientTest` 把返回断言改成：

```java
StepVerifier.create(client.embed("local-lexical-v1", "semantic cache"))
        .assertNext(result -> {
            assertThat(result.provider()).isEqualTo("local-lexical");
            assertThat(result.model()).isEqualTo("local-lexical-v1");
            assertThat(result.dimensions()).isEqualTo(256);
            assertThat(result.promptTokens()).isNull();
            assertThat(result.vector()).hasSize(256);
        })
        .verifyComplete();
```

- [ ] **Step 2: Run focused tests and verify compilation fails**

Run:

```bash
mvn -Dtest=EmbeddingResultTest,LocalLexicalEmbeddingClientTest test
```

Expected: FAIL，因为 `EmbeddingResult` 尚不存在且 `EmbeddingClient` 仍返回 `float[]`。

- [ ] **Step 3: Add immutable contracts and update interfaces**

`EmbeddingResult` 使用防御性复制：

```java
public record EmbeddingResult(
        float[] vector,
        String provider,
        String model,
        int dimensions,
        Long promptTokens) {

    public EmbeddingResult {
        Objects.requireNonNull(vector, "vector");
        Objects.requireNonNull(provider, "provider");
        Objects.requireNonNull(model, "model");
        if (dimensions <= 0 || vector.length != dimensions) {
            throw new IllegalArgumentException("Embedding dimensions do not match vector length");
        }
        vector = vector.clone();
    }

    @Override
    public float[] vector() {
        return vector.clone();
    }
}
```

`SemanticCacheProbe`：

```java
public record SemanticCacheProbe(
        RenderedPrompt renderedPrompt,
        String namespace,
        String namespaceHash,
        String embeddingSpace,
        EmbeddingResult embedding) {

    public SemanticCacheProbe {
        Objects.requireNonNull(renderedPrompt, "renderedPrompt");
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(embedding, "embedding");
    }

    public boolean matches(
            String expectedNamespace,
            String expectedNamespaceHash,
            String expectedRendererVersion,
            String expectedSpace) {
        return namespace.equals(expectedNamespace)
                && namespaceHash.equals(expectedNamespaceHash)
                && renderedPrompt.version().equals(expectedRendererVersion)
                && embeddingSpace.equals(expectedSpace);
    }
}
```

`SemanticCacheQuery`：

```java
public record SemanticCacheQuery(
        String namespace,
        String namespaceHash,
        String rendererVersion,
        String embeddingSpace,
        float[] vector,
        int topK) {

    public SemanticCacheQuery {
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(rendererVersion, "rendererVersion");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(vector, "vector");
        if (topK <= 0) {
            throw new IllegalArgumentException("topK must be positive");
        }
        vector = vector.clone();
    }

    @Override
    public float[] vector() {
        return vector.clone();
    }
}
```

接口改为：

```java
public interface EmbeddingClient {
    Mono<EmbeddingResult> embed(String model, String input);
}

public interface VectorStore {
    Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query);
    Mono<Void> upsert(SemanticCacheEntry entry);
}
```

`SemanticCacheEntry` 收敛为真正需要的字段：

```java
public record SemanticCacheEntry(
        String id,
        String namespace,
        String namespaceHash,
        String promptHash,
        String rendererVersion,
        String embeddingSpace,
        float[] embedding,
        Object responseBody,
        Instant createdAt,
        Instant expiresAt) {

    public SemanticCacheEntry {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(promptHash, "promptHash");
        Objects.requireNonNull(rendererVersion, "rendererVersion");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(embedding, "embedding");
        Objects.requireNonNull(responseBody, "responseBody");
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(expiresAt, "expiresAt");
        embedding = embedding.clone();
    }

    @Override
    public float[] embedding() {
        return embedding.clone();
    }
}
```

查询结果不返回大向量，新增最小候选对象并调整计分包装：

```java
public record SemanticCacheCandidate(
        String id,
        String namespace,
        String namespaceHash,
        String promptHash,
        String rendererVersion,
        String embeddingSpace,
        Object responseBody,
        Instant createdAt) {

    public SemanticCacheCandidate {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(namespace, "namespace");
        Objects.requireNonNull(namespaceHash, "namespaceHash");
        Objects.requireNonNull(promptHash, "promptHash");
        Objects.requireNonNull(rendererVersion, "rendererVersion");
        Objects.requireNonNull(embeddingSpace, "embeddingSpace");
        Objects.requireNonNull(responseBody, "responseBody");
        Objects.requireNonNull(createdAt, "createdAt");
    }
}

public record ScoredSemanticCacheEntry(
        SemanticCacheCandidate entry,
        float similarity) {
}
```

`LocalLexicalEmbeddingClient.embed` 返回：

```java
return Mono.fromSupplier(() -> {
    float[] vector = embed(input);
    return new EmbeddingResult(vector, "local-lexical", model, vector.length, null);
});
```

`InMemoryVectorStore.search` 使用 `SemanticCacheQuery` 并在计算相似度前过滤 Renderer 与 Space：

```java
List<SemanticCacheEntry> namespaceEntries = entries.getOrDefault(query.namespace(), List.of());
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
```

同一 Task 内必须让 `DefaultSemanticCache` 继续编译；Probe 尚未引入时仍允许 Lookup/Store 各调用一次 Embedding，但改用新结果和 Query：

```java
@Override
public Mono<SemanticCacheLookup> lookup(GatewayContext context) {
    RenderedPrompt rendered = renderer.render(context.request());
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    String cacheNamespace = namespace.namespace(context);
    String namespaceHash = namespace.namespaceHash(context);
    return embeddingClient.embed(semantic.getEmbedding().getModel(), rendered.text())
            .flatMap(embedding -> vectorStore.search(new SemanticCacheQuery(
                            cacheNamespace,
                            namespaceHash,
                            rendered.version(),
                            embedding.model(),
                            embedding.vector(),
                            semantic.getTopK()))
                    .map(results -> results.stream()
                            .filter(result -> rendered.version().equals(
                                    result.entry().rendererVersion()))
                            .filter(result -> embedding.model().equals(
                                    result.entry().embeddingSpace()))
                            .findFirst()
                            .map(result -> result.similarity() >= semantic.getThreshold()
                                    ? SemanticCacheLookup.hit(
                                            result.entry().responseBody(), result.similarity())
                                    : SemanticCacheLookup.miss(result.similarity()))
                            .orElseGet(SemanticCacheLookup::miss)));
}

@Override
public Mono<Void> store(GatewayContext context, GatewayResponse response) {
    if (!context.providerBackedResponse() || !isCacheable(context)) {
        return Mono.empty();
    }
    RenderedPrompt rendered = renderer.render(context.request());
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    Instant createdAt = clock.instant();
    return embeddingClient.embed(semantic.getEmbedding().getModel(), rendered.text())
            .flatMap(embedding -> vectorStore.upsert(new SemanticCacheEntry(
                    rendered.hash(),
                    namespace.namespace(context),
                    namespace.namespaceHash(context),
                    rendered.hash(),
                    rendered.version(),
                    embedding.model(),
                    embedding.vector(),
                    response.body(),
                    createdAt,
                    createdAt.plus(semantic.getTtl()))));
}
```

`SemanticCacheNamespace` 在此 Task 就提供稳定 Hash，供新 Query/Entry 使用：

```java
public String namespaceHash(GatewayContext context) {
    return hash(namespace(context));
}

String hash(String value) {
    try {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        return HexFormat.of().formatHex(digest.digest(
                value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException error) {
        throw new IllegalStateException("SHA-256 is not available", error);
    }
}
```

- [ ] **Step 4: Update in-memory tests with complete query metadata**

把测试 Query 统一构造成：

```java
private SemanticCacheQuery query(String namespace, float[] vector, int topK) {
    return new SemanticCacheQuery(
            namespace,
            "namespace-hash",
            CanonicalPromptRenderer.VERSION,
            "local-lexical-v1-256-v1",
            vector,
            topK);
}
```

新增隔离测试：

```java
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
void namespaceHashIsStableAndDoesNotExposeTenantOrModel() {
    SemanticCacheNamespace namespace = new SemanticCacheNamespace();
    ChatRequest request = new ChatRequest();
    request.setModel("deepseek-chat");
    request.setMessages(List.of());
    GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
    context.apiKey(new ApiKeyInfo("key-id", "tenant-a", 10, 10));

    String hash = namespace.namespaceHash(context);

    assertThat(hash).hasSize(64).matches("[0-9a-f]{64}");
    assertThat(hash).isEqualTo(namespace.namespaceHash(context));
    assertThat(hash).doesNotContain("tenant-a", "deepseek-chat");
}
```

- [ ] **Step 5: Run focused tests**

Run:

```bash
mvn -Dtest=EmbeddingResultTest,LocalLexicalEmbeddingClientTest,InMemoryVectorStoreTest,SemanticCacheNamespaceTest,DefaultSemanticCacheTest test
```

Expected: PASS。

- [ ] **Step 6: Commit contract upgrade**

```bash
git add src/main/java/com/llmgateway/semantic/EmbeddingResult.java \
  src/main/java/com/llmgateway/semantic/SemanticCacheProbe.java \
  src/main/java/com/llmgateway/semantic/SemanticCacheQuery.java \
  src/main/java/com/llmgateway/semantic/SemanticCacheCandidate.java \
  src/main/java/com/llmgateway/semantic/EmbeddingClient.java \
  src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java \
  src/main/java/com/llmgateway/semantic/VectorStore.java \
  src/main/java/com/llmgateway/semantic/SemanticCacheEntry.java \
  src/main/java/com/llmgateway/semantic/ScoredSemanticCacheEntry.java \
  src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java \
  src/main/java/com/llmgateway/semantic/SemanticCacheNamespace.java \
  src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java \
  src/test/java/com/llmgateway/semantic/EmbeddingResultTest.java \
  src/test/java/com/llmgateway/semantic/LocalLexicalEmbeddingClientTest.java \
  src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java \
  src/test/java/com/llmgateway/semantic/SemanticCacheNamespaceTest.java \
  src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java
git commit -m "refactor: 升级语义缓存向量契约"
```

---

### Task 2: 增加生产 Embedding 配置校验

**Files:**
- Modify: `src/main/java/com/llmgateway/config/GatewayProperties.java:463-619`
- Create: `src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java`
- Modify: `src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java`
- Create: `src/test/java/com/llmgateway/config/SemanticCacheConfigurationValidatorTest.java`

**Interfaces:**
- Consumes: `GatewayProperties.Semantic`。
- Produces: 完整的 `SemanticEmbedding`、`SemanticResilience`、`SemanticCircuitBreaker` 配置和启动期 `validate()`。

- [ ] **Step 1: Write failing default and conditional-validation tests**

在默认值测试中加入：

```java
assertThat(semantic.getEmbedding().getProvider()).isEqualTo("local-lexical");
assertThat(semantic.getEmbedding().getDimensions()).isEqualTo(256);
assertThat(semantic.getEmbedding().getSpaceId()).isEqualTo("local-lexical-v1-256-v1");
assertThat(semantic.getEmbedding().getTimeout()).isEqualTo(Duration.ofSeconds(1));
assertThat(semantic.getEmbedding().getInputPer1k()).isNull();
assertThat(semantic.getEmbedding().getCurrency()).isNull();
assertThat(semantic.getResilience().getEmbedding().getMinimumNumberOfCalls()).isEqualTo(10);
assertThat(semantic.getResilience().getEmbedding().getWaitDurationOpen()).isEqualTo(Duration.ofSeconds(30));
```

在新 Validator 测试中覆盖：

```java
@Test
void enabledOpenAiEmbeddingRequiresApiKeyAndSpace() {
    GatewayProperties properties = validProperties();
    properties.getCache().getSemantic().getEmbedding().setApiKey("");

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic embedding api-key is required");
}

@Test
void priceAndCurrencyMustBeConfiguredTogether() {
    GatewayProperties properties = validProperties();
    properties.getCache().getSemantic().getEmbedding().setInputPer1k(0.0005);
    properties.getCache().getSemantic().getEmbedding().setCurrency(null);

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .hasMessage("Semantic embedding price and currency must be configured together");
}

@Test
void rejectsUnknownAdaptersAndInvalidBreakerValues() {
    GatewayProperties unknownAdapter = validProperties();
    unknownAdapter.getCache().getSemantic().getEmbedding().setType("mystery");

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(unknownAdapter).validate())
            .hasMessage("Unsupported semantic embedding type: mystery");

    GatewayProperties invalidBreaker = validProperties();
    invalidBreaker.getCache().getSemantic().getResilience().getEmbedding()
            .setMinimumNumberOfCalls(21);

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(invalidBreaker).validate())
            .hasMessage("Semantic embedding circuit-breaker minimum calls must not exceed window size");
}

private GatewayProperties validProperties() {
    GatewayProperties properties = new GatewayProperties();
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    semantic.setEnabled(true);
    GatewayProperties.SemanticEmbedding embedding = semantic.getEmbedding();
    embedding.setType("openai-compatible");
    embedding.setProvider("bailian");
    embedding.setBaseUrl("https://dashscope.aliyuncs.com/compatible-mode/v1");
    embedding.setApiKey("test-key");
    embedding.setModel("text-embedding-v4");
    embedding.setDimensions(1024);
    embedding.setSpaceId("qwen-text-embedding-v4-1024-v1");
    return properties;
}
```

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
mvn -Dtest=GatewayPropertiesSemanticCacheTest,SemanticCacheConfigurationValidatorTest test
```

Expected: FAIL，因为新属性和 Validator 尚不存在。

- [ ] **Step 3: Extend GatewayProperties with exact defaults**

`SemanticEmbedding` 增加：

```java
private String provider = "local-lexical";
private String baseUrl;
private String apiKey;
private int dimensions = 256;
private String spaceId = "local-lexical-v1-256-v1";
private Double inputPer1k;
private String currency;
```

`Semantic` 增加：

```java
@Valid
private SemanticResilience resilience = new SemanticResilience();
```

新增配置类：

```java
public static class SemanticResilience {
    @Valid
    private SemanticCircuitBreaker embedding = new SemanticCircuitBreaker();
    @Valid
    private SemanticCircuitBreaker vectorStore = new SemanticCircuitBreaker();

    public SemanticCircuitBreaker getEmbedding() {
        return embedding;
    }

    public void setEmbedding(SemanticCircuitBreaker embedding) {
        this.embedding = embedding;
    }

    public SemanticCircuitBreaker getVectorStore() {
        return vectorStore;
    }

    public void setVectorStore(SemanticCircuitBreaker vectorStore) {
        this.vectorStore = vectorStore;
    }
}

public static class SemanticCircuitBreaker {
    private float failureRateThreshold = 50;
    private int slidingWindowSize = 20;
    private int minimumNumberOfCalls = 10;
    private Duration waitDurationOpen = Duration.ofSeconds(30);
    private int permittedCallsHalfOpen = 3;

    public float getFailureRateThreshold() {
        return failureRateThreshold;
    }

    public void setFailureRateThreshold(float failureRateThreshold) {
        this.failureRateThreshold = failureRateThreshold;
    }

    public int getSlidingWindowSize() {
        return slidingWindowSize;
    }

    public void setSlidingWindowSize(int slidingWindowSize) {
        this.slidingWindowSize = slidingWindowSize;
    }

    public int getMinimumNumberOfCalls() {
        return minimumNumberOfCalls;
    }

    public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
        this.minimumNumberOfCalls = minimumNumberOfCalls;
    }

    public Duration getWaitDurationOpen() {
        return waitDurationOpen;
    }

    public void setWaitDurationOpen(Duration waitDurationOpen) {
        this.waitDurationOpen = waitDurationOpen;
    }

    public int getPermittedCallsHalfOpen() {
        return permittedCallsHalfOpen;
    }

    public void setPermittedCallsHalfOpen(int permittedCallsHalfOpen) {
        this.permittedCallsHalfOpen = permittedCallsHalfOpen;
    }
}
```

`SemanticEmbedding` 保留现有 `type`、`model`、`timeout` 访问器，并加入以下访问器：

```java
public String getProvider() {
    return provider;
}

public void setProvider(String provider) {
    this.provider = provider;
}

public String getBaseUrl() {
    return baseUrl;
}

public void setBaseUrl(String baseUrl) {
    this.baseUrl = baseUrl;
}

public String getApiKey() {
    return apiKey;
}

public void setApiKey(String apiKey) {
    this.apiKey = apiKey;
}

public int getDimensions() {
    return dimensions;
}

public void setDimensions(int dimensions) {
    this.dimensions = dimensions;
}

public String getSpaceId() {
    return spaceId;
}

public void setSpaceId(String spaceId) {
    this.spaceId = spaceId;
}

public Double getInputPer1k() {
    return inputPer1k;
}

public void setInputPer1k(Double inputPer1k) {
    this.inputPer1k = inputPer1k;
}

public String getCurrency() {
    return currency;
}

public void setCurrency(String currency) {
    this.currency = currency;
}
```

`Semantic` 增加以下访问器，不引入 Lombok：

```java
public SemanticResilience getResilience() {
    return resilience;
}

public void setResilience(SemanticResilience resilience) {
    this.resilience = resilience;
}
```

- [ ] **Step 4: Implement explicit validator**

实现为 `@Component` + `InitializingBean`，并保留包级 `validate()` 供测试调用：

```java
@Component
public class SemanticCacheConfigurationValidator implements InitializingBean {
    private final GatewayProperties properties;

    public SemanticCacheConfigurationValidator(GatewayProperties properties) {
        this.properties = properties;
    }

    @Override
    public void afterPropertiesSet() {
        validate();
    }

    void validate() {
        GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
        require(semantic.getThreshold() >= 0 && semantic.getThreshold() <= 1,
                "Semantic threshold must be between 0 and 1");
        require(semantic.getTopK() > 0, "Semantic top-k must be positive");
        require(semantic.getMaxEntriesPerNamespace() > 0,
                "Semantic max-entries-per-namespace must be positive");

        GatewayProperties.SemanticEmbedding embedding = semantic.getEmbedding();
        require(StringUtils.hasText(embedding.getType()), "Semantic embedding type is required");
        require(Set.of("local-lexical", "openai-compatible").contains(embedding.getType()),
                "Unsupported semantic embedding type: " + embedding.getType());
        require(StringUtils.hasText(embedding.getModel()), "Semantic embedding model is required");
        require(StringUtils.hasText(embedding.getSpaceId()), "Semantic embedding space-id is required");
        require(embedding.getDimensions() > 0, "Semantic embedding dimensions must be positive");
        require(embedding.getTimeout() != null && !embedding.getTimeout().isNegative()
                        && !embedding.getTimeout().isZero(),
                "Semantic embedding timeout must be positive");

        if ("openai-compatible".equals(embedding.getType())) {
            require(StringUtils.hasText(embedding.getBaseUrl()),
                    "Semantic embedding base-url is required");
            require(StringUtils.hasText(embedding.getProvider()),
                    "Semantic embedding provider is required");
            if (semantic.isEnabled()) {
                require(StringUtils.hasText(embedding.getApiKey()),
                        "Semantic embedding api-key is required");
            }
        }

        boolean hasPrice = embedding.getInputPer1k() != null;
        boolean hasCurrency = StringUtils.hasText(embedding.getCurrency());
        require(hasPrice == hasCurrency,
                "Semantic embedding price and currency must be configured together");
        if (hasPrice) {
            require(Double.isFinite(embedding.getInputPer1k())
                            && embedding.getInputPer1k() >= 0,
                    "Semantic embedding input-per-1k must be finite and non-negative");
            require(embedding.getCurrency().matches("[A-Z]{3}"),
                    "Semantic embedding currency must be an ISO 4217 code");
        }

        GatewayProperties.SemanticVectorStore vectorStore = semantic.getVectorStore();
        require("in-memory".equals(vectorStore.getType()),
                "Unsupported semantic vector-store type: " + vectorStore.getType());
        validateCircuitBreaker("embedding", semantic.getResilience().getEmbedding());
        validateCircuitBreaker("vector-store", semantic.getResilience().getVectorStore());
    }

    private void validateCircuitBreaker(
            String name,
            GatewayProperties.SemanticCircuitBreaker circuitBreaker) {
        require(circuitBreaker.getFailureRateThreshold() > 0
                        && circuitBreaker.getFailureRateThreshold() <= 100,
                "Semantic " + name + " circuit-breaker failure rate must be in (0, 100]");
        require(circuitBreaker.getSlidingWindowSize() > 0,
                "Semantic " + name + " circuit-breaker window size must be positive");
        require(circuitBreaker.getMinimumNumberOfCalls() > 0,
                "Semantic " + name + " circuit-breaker minimum calls must be positive");
        require(circuitBreaker.getMinimumNumberOfCalls()
                        <= circuitBreaker.getSlidingWindowSize(),
                "Semantic " + name
                        + " circuit-breaker minimum calls must not exceed window size");
        require(circuitBreaker.getWaitDurationOpen() != null
                        && !circuitBreaker.getWaitDurationOpen().isZero()
                        && !circuitBreaker.getWaitDurationOpen().isNegative(),
                "Semantic " + name + " circuit-breaker open wait must be positive");
        require(circuitBreaker.getPermittedCallsHalfOpen() > 0,
                "Semantic " + name + " circuit-breaker half-open calls must be positive");
    }

    private void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
```

- [ ] **Step 5: Run configuration tests**

Run:

```bash
mvn -Dtest=GatewayPropertiesSemanticCacheTest,SemanticCacheConfigurationValidatorTest test
```

Expected: PASS。

- [ ] **Step 6: Commit configuration contract**

```bash
git add src/main/java/com/llmgateway/config/GatewayProperties.java \
  src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java \
  src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java \
  src/test/java/com/llmgateway/config/SemanticCacheConfigurationValidatorTest.java
git commit -m "feat: 增加生产语义缓存配置校验"
```

---

### Task 3: 实现 OpenAI-Compatible Embedding 传输

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/EmbeddingErrorCategory.java`
- Create: `src/main/java/com/llmgateway/semantic/EmbeddingClientException.java`
- Create: `src/main/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClient.java`
- Create: `src/test/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClientTest.java`

**Interfaces:**
- Consumes: `WebClient.Builder`、`GatewayProperties.SemanticEmbedding`。
- Produces: 一个不带 Spring 注解、可直接构造测试的 `OpenAiCompatibleEmbeddingClient`。

- [ ] **Step 1: Write failing HTTP contract tests with Reactor Netty**

测试类使用 `HttpServer.create().port(0)` 启动本地服务，在 `@AfterEach` 调用 `disposeNow()`。先定义完整测试夹具：

```java
private final AtomicReference<String> body = new AtomicReference<>();
private final AtomicReference<String> authorization = new AtomicReference<>();
private DisposableServer server;

@AfterEach
void stopServer() {
    if (server != null) {
        server.disposeNow();
    }
}

private OpenAiCompatibleEmbeddingClient client(int port, int dimensions, String apiKey) {
    GatewayProperties.SemanticEmbedding properties = new GatewayProperties.SemanticEmbedding();
    properties.setType("openai-compatible");
    properties.setProvider("bailian");
    properties.setBaseUrl("http://127.0.0.1:" + port + "/v1/");
    properties.setApiKey(apiKey);
    properties.setModel("text-embedding-v4");
    properties.setDimensions(dimensions);
    properties.setSpaceId("qwen-text-embedding-v4-" + dimensions + "-v1");
    return new OpenAiCompatibleEmbeddingClient(WebClient.builder(), properties);
}
```

成功请求测试：

```java
@Test
void postsOpenAiCompatibleRequestAndReturnsUsage() {
    server = HttpServer.create()
            .port(0)
            .handle((request, response) -> {
                authorization.set(request.requestHeaders().get(HttpHeaders.AUTHORIZATION));
                return request.receive().aggregate().asString()
                    .doOnNext(body::set)
                    .then(response.status(200)
                            .header("Content-Type", "application/json")
                            .sendString(Mono.just("""
                                    {"object":"list","model":"text-embedding-v4",
                                     "data":[{"index":0,"embedding":[0.1,0.2]}],
                                     "usage":{"prompt_tokens":7,"total_tokens":7}}
                                    """))
                            .then());
            })
            .bindNow();

    OpenAiCompatibleEmbeddingClient client = client(server.port(), 2, "secret-test-key");

    StepVerifier.create(client.embed("text-embedding-v4", "hello"))
            .assertNext(result -> {
                assertThat(result.vector()).containsExactly(0.1f, 0.2f);
                assertThat(result.promptTokens()).isEqualTo(7L);
                assertThat(result.provider()).isEqualTo("bailian");
            })
            .verifyComplete();

    assertThat(body.get()).contains("\"model\":\"text-embedding-v4\"")
            .contains("\"input\":\"hello\"")
            .contains("\"dimensions\":2")
            .contains("\"encoding_format\":\"float\"");
    assertThat(authorization).hasValue("Bearer secret-test-key");
}
```

使用以下辅助方法和参数化测试覆盖 HTTP 分类，且错误正文不会进入异常：

```java
private OpenAiCompatibleEmbeddingClient clientReturning(int status, String responseBody) {
    server = HttpServer.create()
            .port(0)
            .handle((request, response) -> response.status(status)
                    .header("Content-Type", "application/json")
                    .sendString(Mono.just(responseBody))
                    .then())
            .bindNow();
    return client(server.port(), 2, "secret-test-key");
}

@ParameterizedTest
@CsvSource({
        "401,AUTHENTICATION",
        "403,AUTHENTICATION",
        "429,RATE_LIMIT",
        "400,CLIENT",
        "500,SERVER"
})
void mapsHttpStatusWithoutLeakingBody(int status, EmbeddingErrorCategory category) {
    OpenAiCompatibleEmbeddingClient client = clientReturning(
            status,
            "{\"error\":\"secret-test-key hello\"}");

    StepVerifier.create(client.embed("text-embedding-v4", "hello"))
            .expectErrorSatisfies(error -> {
                assertThat(error).isInstanceOf(EmbeddingClientException.class);
                EmbeddingClientException exception = (EmbeddingClientException) error;
                assertThat(exception.category()).isEqualTo(category);
                assertThat(exception.statusCode()).isEqualTo(status);
                assertThat(exception.getMessage())
                        .doesNotContain("secret-test-key")
                        .doesNotContain("hello");
            })
            .verify();
}
```

使用同一个 `clientReturning(200, json)` 辅助方法分别传入以下响应，并断言 `PROTOCOL`：

```java
@ParameterizedTest
@ValueSource(strings = {
        "{\"data\":[]}",
        "{\"data\":[{\"index\":0,\"embedding\":[0.1,0.2]},{\"index\":1,\"embedding\":[0.3,0.4]}]}",
        "{\"data\":[{\"index\":1,\"embedding\":[0.1,0.2]}]}",
        "{\"data\":[{\"index\":0,\"embedding\":[0.1]}]}",
        "{\"data\":[{\"index\":0,\"embedding\":[0.0,0.0]}]}",
        "{\"model\":\"   \",\"data\":[{\"index\":0,\"embedding\":[0.1,0.2]}]}"
})
void rejectsInvalidEmbeddingPayload(String json) {
    StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
            .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                    && exception.category() == EmbeddingErrorCategory.PROTOCOL)
            .verify();
}

@Test
void fallsBackToTotalTokens() {
    String json = """
            {"data":[{"index":0,"embedding":[0.1,0.2]}],
             "usage":{"total_tokens":9}}
            """;

    StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
            .assertNext(result -> assertThat(result.promptTokens()).isEqualTo(9L))
            .verifyComplete();
}

@Test
void rejectsEmptyResponseBody() {
    StepVerifier.create(clientReturning(200, "")
                    .embed("text-embedding-v4", "hello"))
            .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                    && exception.category() == EmbeddingErrorCategory.PROTOCOL)
            .verify();
}
```

非法数值与网络错误测试写成：

```java
@Test
void mapsNonFiniteJsonNumberToProtocolError() {
    String json = "{\"data\":[{\"index\":0,\"embedding\":[NaN,0.2]}]}";

    StepVerifier.create(clientReturning(200, json).embed("text-embedding-v4", "hello"))
            .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                    && exception.category() == EmbeddingErrorCategory.PROTOCOL)
            .verify();
}

@Test
void mapsConnectionFailureToNetworkError() {
    server = HttpServer.create().port(0).bindNow();
    int closedPort = server.port();
    server.disposeNow();
    server = null;

    StepVerifier.create(client(closedPort, 2, "secret-test-key")
                    .embed("text-embedding-v4", "hello"))
            .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                    && exception.category() == EmbeddingErrorCategory.NETWORK)
            .verify();
}
```

- [ ] **Step 2: Run test and verify failure**

Run:

```bash
mvn -Dtest=OpenAiCompatibleEmbeddingClientTest test
```

Expected: FAIL，因为客户端和异常类型尚不存在。

- [ ] **Step 3: Add stable error types**

```java
public enum EmbeddingErrorCategory {
    CONFIGURATION,
    AUTHENTICATION,
    RATE_LIMIT,
    CLIENT,
    SERVER,
    NETWORK,
    TIMEOUT,
    PROTOCOL
}

public class EmbeddingClientException extends RuntimeException {
    private final EmbeddingErrorCategory category;
    private final Integer statusCode;

    public EmbeddingClientException(
            EmbeddingErrorCategory category,
            Integer statusCode,
            String message,
            Throwable cause) {
        super(message, cause);
        this.category = category;
        this.statusCode = statusCode;
    }

    public EmbeddingErrorCategory category() {
        return category;
    }

    public Integer statusCode() {
        return statusCode;
    }
}
```

异常消息只允许包含 Provider、状态码和错误类别。

- [ ] **Step 4: Implement request/response mapping and vector validation**

客户端构造时计算 Endpoint：

```java
String baseUrl = embedding.getBaseUrl().replaceFirst("/+$", "");
this.endpoint = URI.create(baseUrl + "/embeddings");
this.webClient = webClientBuilder.clone().build();
```

使用私有 Jackson Records：

```java
private record EmbeddingRequest(
        String model,
        String input,
        int dimensions,
        @JsonProperty("encoding_format") String encodingFormat) {
}

private record EmbeddingResponse(
        String model,
        List<EmbeddingData> data,
        EmbeddingUsage usage) {
}

private record EmbeddingData(int index, List<Double> embedding) {
}

private record EmbeddingUsage(
        @JsonProperty("prompt_tokens") Long promptTokens,
        @JsonProperty("total_tokens") Long totalTokens) {
}
```

请求主链路：

```java
return webClient.post()
        .uri(endpoint)
        .header(HttpHeaders.AUTHORIZATION, "Bearer " + embedding.getApiKey())
        .contentType(MediaType.APPLICATION_JSON)
        .accept(MediaType.APPLICATION_JSON)
        .bodyValue(new EmbeddingRequest(model, input, embedding.getDimensions(), "float"))
        .exchangeToMono(response -> {
            if (response.statusCode().isError()) {
                EmbeddingClientException error = httpError(response.statusCode().value());
                return response.releaseBody().then(Mono.error(error));
            }
            return response.bodyToMono(EmbeddingResponse.class);
        })
        .switchIfEmpty(Mono.error(protocol("Embedding provider returned an empty response")))
        .map(response -> toResult(model, response))
        .onErrorMap(WebClientRequestException.class, error -> new EmbeddingClientException(
                EmbeddingErrorCategory.NETWORK,
                null,
                "Embedding provider request failed",
                error))
        .onErrorMap(
                error -> !(error instanceof EmbeddingClientException),
                error -> new EmbeddingClientException(
                        EmbeddingErrorCategory.PROTOCOL,
                        null,
                        "Embedding provider returned an invalid response",
                        error));
```

HTTP 分类和响应转换使用完整实现：

```java
private EmbeddingClientException httpError(int status) {
    EmbeddingErrorCategory category;
    if (status == 401 || status == 403) {
        category = EmbeddingErrorCategory.AUTHENTICATION;
    } else if (status == 429) {
        category = EmbeddingErrorCategory.RATE_LIMIT;
    } else if (status >= 400 && status < 500) {
        category = EmbeddingErrorCategory.CLIENT;
    } else {
        category = EmbeddingErrorCategory.SERVER;
    }
    return new EmbeddingClientException(
            category,
            status,
            "Embedding provider returned HTTP " + status + " (" + category + ")",
            null);
}

private EmbeddingResult toResult(String requestedModel, EmbeddingResponse response) {
    if (response == null || response.data() == null || response.data().size() != 1) {
        throw protocol("Embedding response must contain exactly one result");
    }
    if (response.model() != null && response.model().isBlank()) {
        throw protocol("Embedding response model must not be blank");
    }

    EmbeddingData data = response.data().getFirst();
    if (data.index() != 0 || data.embedding() == null || data.embedding().isEmpty()) {
        throw protocol("Embedding response result is invalid");
    }
    if (data.embedding().size() != embedding.getDimensions()) {
        throw protocol("Embedding response dimensions do not match configuration");
    }

    float[] vector = new float[data.embedding().size()];
    double normSquared = 0;
    for (int index = 0; index < data.embedding().size(); index++) {
        Double value = data.embedding().get(index);
        if (value == null || !Double.isFinite(value)) {
            throw protocol("Embedding response contains a non-finite value");
        }
        vector[index] = value.floatValue();
        if (!Float.isFinite(vector[index])) {
            throw protocol("Embedding response contains a non-finite float value");
        }
        normSquared += vector[index] * vector[index];
    }
    if (normSquared == 0) {
        throw protocol("Embedding response contains a zero vector");
    }

    Long promptTokens = response.usage() == null
            ? null
            : response.usage().promptTokens() != null
                    ? response.usage().promptTokens()
                    : response.usage().totalTokens();
    return new EmbeddingResult(
            vector,
            embedding.getProvider(),
            response.model() == null ? requestedModel : response.model(),
            vector.length,
            promptTokens);
}

private EmbeddingClientException protocol(String message) {
    return new EmbeddingClientException(
            EmbeddingErrorCategory.PROTOCOL,
            null,
            message,
            null);
}
```

- [ ] **Step 5: Run HTTP adapter tests**

Run:

```bash
mvn -Dtest=OpenAiCompatibleEmbeddingClientTest test
```

Expected: PASS，测试输出不含测试 Key。

- [ ] **Step 6: Commit HTTP adapter**

```bash
git add src/main/java/com/llmgateway/semantic/EmbeddingErrorCategory.java \
  src/main/java/com/llmgateway/semantic/EmbeddingClientException.java \
  src/main/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClient.java \
  src/test/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClientTest.java
git commit -m "feat: 接入 OpenAI 兼容 Embedding"
```

---

### Task 4: 增加 Embedding 超时、熔断与成本指标

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/SemanticDependency.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticDependencyFailure.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticDependencyException.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticDependencyGuard.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticEmbeddingTelemetry.java`
- Modify: `src/main/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClient.java`
- Create: `src/test/java/com/llmgateway/semantic/SemanticDependencyGuardTest.java`
- Create: `src/test/java/com/llmgateway/semantic/SemanticEmbeddingTelemetryTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClientTest.java`

**Interfaces:**
- Consumes: `GatewayProperties`、`MeterRegistry`、`EmbeddingClientException`。
- Produces: `Mono<T> SemanticDependencyGuard.execute(SemanticDependency dependency, Duration timeout, Supplier<Mono<T>> call)`。

- [ ] **Step 1: Write failing timeout and breaker tests**

```java
@Test
void timesOutOptionalDependencyWithoutRetrying() {
    AtomicInteger calls = new AtomicInteger();
    GatewayProperties properties = new GatewayProperties();
    SemanticDependencyGuard guard = new SemanticDependencyGuard(
            properties,
            new SimpleMeterRegistry());

    StepVerifier.create(guard.execute(
                    SemanticDependency.EMBEDDING,
                    Duration.ofMillis(20),
                    () -> {
                        calls.incrementAndGet();
                        return Mono.never();
                    }))
            .expectErrorMatches(error -> error instanceof SemanticDependencyException exception
                    && exception.dependency() == SemanticDependency.EMBEDDING
                    && exception.failure() == SemanticDependencyFailure.TIMEOUT)
            .verify();

    assertThat(calls).hasValue(1);
}
```

连续失败和隔离测试使用 Guard 的包级只读访问器：

```java
@Test
void opensOnlyTheFailingDependencyAfterMinimumCalls() {
    SemanticDependencyGuard guard = new SemanticDependencyGuard(
            new GatewayProperties(),
            new SimpleMeterRegistry());

    for (int attempt = 0; attempt < 10; attempt++) {
        StepVerifier.create(guard.execute(
                        SemanticDependency.EMBEDDING,
                        Duration.ofSeconds(1),
                        () -> Mono.error(new IllegalStateException("failed"))))
                .expectError()
                .verify();
    }

    assertThat(guard.circuitBreaker(SemanticDependency.EMBEDDING).getState())
            .isEqualTo(CircuitBreaker.State.OPEN);
    assertThat(guard.circuitBreaker(SemanticDependency.VECTOR_STORE).getState())
            .isEqualTo(CircuitBreaker.State.CLOSED);
}
```

- [ ] **Step 2: Write failing metric and currency tests**

```java
@Test
void recordsNativeEmbeddingTokensAndCost() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    SemanticEmbeddingTelemetry telemetry = new SemanticEmbeddingTelemetry(registry);
    GatewayProperties.SemanticEmbedding properties = embeddingProperties();
    properties.setInputPer1k(0.0005);
    properties.setCurrency("CNY");

    telemetry.recordSuccess(
            properties,
            new EmbeddingResult(new float[]{1.0f}, "bailian", "text-embedding-v4", 1, 2_000L),
            Duration.ofMillis(10));

    assertThat(registry.find("gateway.semantic.embedding.tokens")
            .tags("provider", "bailian", "model", "text-embedding-v4")
            .counter().count()).isEqualTo(2_000);
    assertThat(registry.find("gateway.semantic.embedding.cost")
            .tags("provider", "bailian", "model", "text-embedding-v4", "currency", "CNY")
            .counter().count()).isEqualTo(0.001);
}

private GatewayProperties.SemanticEmbedding embeddingProperties() {
    GatewayProperties.SemanticEmbedding properties = new GatewayProperties.SemanticEmbedding();
    properties.setProvider("bailian");
    properties.setModel("text-embedding-v4");
    properties.setDimensions(1);
    properties.setSpaceId("qwen-text-embedding-v4-1-test");
    return properties;
}
```

Usage 缺失时必须保留“未知”语义，不创建伪造 Token/成本：

```java
@Test
void missingUsageDoesNotInventTokensOrCost() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    SemanticEmbeddingTelemetry telemetry = new SemanticEmbeddingTelemetry(registry);
    GatewayProperties.SemanticEmbedding properties = embeddingProperties();
    properties.setInputPer1k(0.0005);
    properties.setCurrency("CNY");

    telemetry.recordSuccess(
            properties,
            new EmbeddingResult(new float[]{1.0f}, "bailian", "text-embedding-v4", 1, null),
            Duration.ofMillis(10));

    assertThat(registry.find("gateway.semantic.embedding.tokens").counter()).isNull();
    assertThat(registry.find("gateway.semantic.embedding.cost").counter()).isNull();
    assertThat(registry.get("gateway.semantic.embedding.requests")
            .tags("provider", "bailian", "model", "text-embedding-v4", "outcome", "success")
            .counter().count()).isEqualTo(1);
}
```

`OpenAiCompatibleEmbeddingClientTest` 的构造辅助方法在本 Task 完整改成四依赖版本，避免沿用 Task 3 的过渡构造器：

```java
private OpenAiCompatibleEmbeddingClient client(int port, int dimensions, String apiKey) {
    return client(port, dimensions, apiKey, Duration.ofSeconds(1));
}

private OpenAiCompatibleEmbeddingClient client(
        int port,
        int dimensions,
        String apiKey,
        Duration timeout) {
    GatewayProperties properties = new GatewayProperties();
    GatewayProperties.SemanticEmbedding embedding =
            properties.getCache().getSemantic().getEmbedding();
    embedding.setType("openai-compatible");
    embedding.setProvider("bailian");
    embedding.setBaseUrl("http://127.0.0.1:" + port + "/v1/");
    embedding.setApiKey(apiKey);
    embedding.setModel("text-embedding-v4");
    embedding.setDimensions(dimensions);
    embedding.setSpaceId("qwen-text-embedding-v4-" + dimensions + "-v1");
    embedding.setTimeout(timeout);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    return new OpenAiCompatibleEmbeddingClient(
            WebClient.builder(),
            embedding,
            new SemanticDependencyGuard(properties, registry),
            new SemanticEmbeddingTelemetry(registry));
}
```

再增加真实客户端超时映射测试；服务器只计数但不返回响应，从而同时证明没有请求内重试：

```java
@Test
void mapsTimeoutWithoutRetrying() {
    AtomicInteger requests = new AtomicInteger();
    server = HttpServer.create()
            .port(0)
            .handle((request, response) -> {
                requests.incrementAndGet();
                return Mono.never();
            })
            .bindNow();
    OpenAiCompatibleEmbeddingClient client = client(
            server.port(), 2, "secret-test-key", Duration.ofMillis(200));

    StepVerifier.create(client.embed("text-embedding-v4", "hello"))
            .expectErrorMatches(error -> error instanceof EmbeddingClientException exception
                    && exception.category() == EmbeddingErrorCategory.TIMEOUT)
            .verify();

    assertThat(requests).hasValue(1);
}
```

- [ ] **Step 3: Run tests and verify failure**

Run:

```bash
mvn -Dtest=SemanticDependencyGuardTest,SemanticEmbeddingTelemetryTest,OpenAiCompatibleEmbeddingClientTest test
```

Expected: FAIL，因为 Guard、Telemetry 与四依赖客户端构造器尚不存在。

- [ ] **Step 4: Implement independent guards**

```java
public enum SemanticDependency {
    EMBEDDING("embedding"),
    VECTOR_STORE("vector_store");

    private final String metricTag;

    SemanticDependency(String metricTag) {
        this.metricTag = metricTag;
    }

    public String metricTag() {
        return metricTag;
    }
}

public enum SemanticDependencyFailure {
    TIMEOUT,
    CIRCUIT_OPEN
}

public class SemanticDependencyException extends RuntimeException {
    private final SemanticDependency dependency;
    private final SemanticDependencyFailure failure;

    public SemanticDependencyException(
            SemanticDependency dependency,
            SemanticDependencyFailure failure,
            Throwable cause) {
        super(dependency.metricTag() + " " + failure.name().toLowerCase(Locale.ROOT), cause);
        this.dependency = dependency;
        this.failure = failure;
    }

    public SemanticDependency dependency() {
        return dependency;
    }

    public SemanticDependencyFailure failure() {
        return failure;
    }
}
```

`SemanticDependencyGuard` 从 `GatewayProperties.SemanticResilience` 构造两个 Circuit Breaker，注册状态 Gauge，并提供包级只读访问器给测试：

```java
@Component
public class SemanticDependencyGuard {
    private final Map<SemanticDependency, CircuitBreaker> circuitBreakers =
            new EnumMap<>(SemanticDependency.class);

public SemanticDependencyGuard(GatewayProperties properties, MeterRegistry meterRegistry) {
    GatewayProperties.SemanticResilience resilience =
            properties.getCache().getSemantic().getResilience();
    circuitBreakers.put(
            SemanticDependency.EMBEDDING,
            createBreaker(SemanticDependency.EMBEDDING, resilience.getEmbedding(), meterRegistry));
    circuitBreakers.put(
            SemanticDependency.VECTOR_STORE,
            createBreaker(SemanticDependency.VECTOR_STORE, resilience.getVectorStore(), meterRegistry));
}

public <T> Mono<T> execute(
        SemanticDependency dependency,
        Duration timeout,
        Supplier<Mono<T>> call) {
    return Mono.defer(call)
            .timeout(timeout)
            .onErrorMap(TimeoutException.class, error -> new SemanticDependencyException(
                    dependency,
                    SemanticDependencyFailure.TIMEOUT,
                    error))
            .transformDeferred(CircuitBreakerOperator.of(circuitBreakers.get(dependency)))
            .onErrorMap(CallNotPermittedException.class, error -> new SemanticDependencyException(
                    dependency,
                    SemanticDependencyFailure.CIRCUIT_OPEN,
                    error));
}

CircuitBreaker circuitBreaker(SemanticDependency dependency) {
    return circuitBreakers.get(dependency);
}

private CircuitBreaker createBreaker(
        SemanticDependency dependency,
        GatewayProperties.SemanticCircuitBreaker properties,
        MeterRegistry meterRegistry) {
    CircuitBreakerConfig config = CircuitBreakerConfig.custom()
            .failureRateThreshold(properties.getFailureRateThreshold())
            .slidingWindowSize(properties.getSlidingWindowSize())
            .minimumNumberOfCalls(properties.getMinimumNumberOfCalls())
            .waitDurationInOpenState(properties.getWaitDurationOpen())
            .permittedNumberOfCallsInHalfOpenState(properties.getPermittedCallsHalfOpen())
            .build();
    CircuitBreaker breaker = CircuitBreaker.of("semantic-" + dependency.metricTag(), config);
    Gauge.builder(
                    "gateway.semantic.dependency.circuitbreaker.state",
                    breaker,
                    value -> stateValue(value.getState()))
            .tag("dependency", dependency.metricTag())
            .register(meterRegistry);
    return breaker;
}

private double stateValue(CircuitBreaker.State state) {
    return switch (state) {
        case CLOSED -> 0;
        case HALF_OPEN -> 1;
        case OPEN, FORCED_OPEN -> 2;
        case DISABLED, METRICS_ONLY -> 0;
    };
}
}
```

链路中不添加 `RetryOperator`；每次 `execute` 只订阅一次 `Supplier<Mono<T>>`。

- [ ] **Step 5: Implement telemetry and integrate the client**

Telemetry 使用 Counter/Timer，不使用 Prompt 或异常消息作为标签：

```java
public void recordSuccess(
        GatewayProperties.SemanticEmbedding properties,
        EmbeddingResult result,
        Duration duration) {
    requestCounter(properties, "success").increment();
    durationTimer(properties, "success").record(duration);
    if (result.promptTokens() != null) {
        tokenCounter(properties).increment(result.promptTokens());
        if (properties.getInputPer1k() != null) {
            costCounter(properties).increment(
                    result.promptTokens() / 1000.0 * properties.getInputPer1k());
        }
    }
}

public void recordFailure(
        GatewayProperties.SemanticEmbedding properties,
        String outcome,
        Duration duration) {
    requestCounter(properties, outcome).increment();
    durationTimer(properties, outcome).record(duration);
}

private Counter requestCounter(
        GatewayProperties.SemanticEmbedding properties,
        String outcome) {
    return Counter.builder("gateway.semantic.embedding.requests")
            .tags("provider", properties.getProvider(),
                    "model", properties.getModel(),
                    "outcome", outcome)
            .register(registry);
}

private Timer durationTimer(
        GatewayProperties.SemanticEmbedding properties,
        String outcome) {
    return Timer.builder("gateway.semantic.embedding.duration")
            .publishPercentileHistogram()
            .tags("provider", properties.getProvider(),
                    "model", properties.getModel(),
                    "outcome", outcome)
            .register(registry);
}

private Counter tokenCounter(GatewayProperties.SemanticEmbedding properties) {
    return Counter.builder("gateway.semantic.embedding.tokens")
            .tags("provider", properties.getProvider(),
                    "model", properties.getModel())
            .register(registry);
}

private Counter costCounter(GatewayProperties.SemanticEmbedding properties) {
    return Counter.builder("gateway.semantic.embedding.cost")
            .tags("provider", properties.getProvider(),
                    "model", properties.getModel(),
                    "currency", properties.getCurrency())
            .register(registry);
}
```

`SemanticEmbeddingTelemetry` 构造器保存 `MeterRegistry registry`；类加 `@Component`，不缓存动态 Meter Tag 之外的请求数据。

`OpenAiCompatibleEmbeddingClient` 在 Task 3 的字段基础上增加 Guard 与 Telemetry，并把原 HTTP 链路原样提取为 `request(String model, String input)`；公开入口只负责一次 Guard、一次计时和稳定错误映射：

```java
private final GatewayProperties.SemanticEmbedding properties;
private final SemanticDependencyGuard guard;
private final SemanticEmbeddingTelemetry telemetry;

public OpenAiCompatibleEmbeddingClient(
        WebClient.Builder webClientBuilder,
        GatewayProperties.SemanticEmbedding properties,
        SemanticDependencyGuard guard,
        SemanticEmbeddingTelemetry telemetry) {
    this.properties = Objects.requireNonNull(properties, "properties");
    this.guard = Objects.requireNonNull(guard, "guard");
    this.telemetry = Objects.requireNonNull(telemetry, "telemetry");
    String baseUrl = properties.getBaseUrl().replaceFirst("/+$", "");
    this.endpoint = URI.create(baseUrl + "/embeddings");
    this.webClient = webClientBuilder.clone().build();
}

@Override
public Mono<EmbeddingResult> embed(String model, String input) {
    return Mono.defer(() -> {
        long start = System.nanoTime();
        return guard.execute(
                        SemanticDependency.EMBEDDING,
                        properties.getTimeout(),
                        () -> request(model, input))
                .doOnSuccess(result -> telemetry.recordSuccess(
                        properties, result, elapsed(start)))
                .doOnError(error -> telemetry.recordFailure(
                        properties, categoryOf(error), elapsed(start)))
                .onErrorMap(
                        error -> error instanceof SemanticDependencyException dependencyError
                                && dependencyError.failure()
                                        == SemanticDependencyFailure.TIMEOUT,
                        error -> new EmbeddingClientException(
                                EmbeddingErrorCategory.TIMEOUT,
                                null,
                                "Embedding provider request timed out",
                                error));
    });
}
```

其中 `request(model, input)` 就是 Task 3 从 `webClient.post()` 到协议校验的完整链路，不再套第二层计时或重试。`System.nanoTime()` 在订阅时读取，避免复用同一个 Mono 时产生错误耗时：

```java
private String categoryOf(Throwable error) {
    if (error instanceof SemanticDependencyException dependencyError) {
        return dependencyError.failure() == SemanticDependencyFailure.TIMEOUT
                ? "timeout"
                : "circuit_open";
    }
    if (error instanceof EmbeddingClientException embeddingError) {
        return embeddingError.category().name().toLowerCase(Locale.ROOT);
    }
    return "unknown";
}

private Duration elapsed(long startNanos) {
    return Duration.ofNanos(System.nanoTime() - startNanos);
}
```

`categoryOf` 对 `SemanticDependencyFailure.TIMEOUT` 返回 `timeout`，对 `CIRCUIT_OPEN` 返回 `circuit_open`，对 `EmbeddingClientException` 返回其枚举小写值，其余返回 `unknown`。客户端在返回调用方前，把 Guard 的 `TIMEOUT` 映射成 `EmbeddingClientException(TIMEOUT)`；熔断打开异常保留为通用语义依赖异常。指标不把 Breaker 名称作为动态标签。

- [ ] **Step 6: Run focused resilience and transport tests**

Run:

```bash
mvn -Dtest=SemanticDependencyGuardTest,SemanticEmbeddingTelemetryTest,OpenAiCompatibleEmbeddingClientTest test
```

Expected: PASS。

- [ ] **Step 7: Commit resilience and metrics**

```bash
git add src/main/java/com/llmgateway/semantic/SemanticDependency.java \
  src/main/java/com/llmgateway/semantic/SemanticDependencyFailure.java \
  src/main/java/com/llmgateway/semantic/SemanticDependencyException.java \
  src/main/java/com/llmgateway/semantic/SemanticDependencyGuard.java \
  src/main/java/com/llmgateway/semantic/SemanticEmbeddingTelemetry.java \
  src/main/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClient.java \
  src/test/java/com/llmgateway/semantic/SemanticDependencyGuardTest.java \
  src/test/java/com/llmgateway/semantic/SemanticEmbeddingTelemetryTest.java \
  src/test/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClientTest.java
git commit -m "feat: 增加 Embedding 容错与成本指标"
```

---

### Task 5: 条件化装配唯一 Adapter Bean

**Files:**
- Create: `src/main/java/com/llmgateway/config/SemanticAdapterConfiguration.java`
- Modify: `src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java:9-13`
- Modify: `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java:13-31`
- Create: `src/test/java/com/llmgateway/config/SemanticAdapterConfigurationTest.java`

**Interfaces:**
- Consumes: `GatewayProperties`、`WebClient.Builder`、`MeterRegistry`、`SemanticDependencyGuard`、`SemanticEmbeddingTelemetry`。
- Produces: 条件化的唯一 `EmbeddingClient` 与唯一 `VectorStore` Bean。

- [ ] **Step 1: Write failing ApplicationContextRunner tests**

```java
private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
        .withUserConfiguration(TestDependencies.class, SemanticAdapterConfiguration.class)
        .withPropertyValues(
                "gateway.providers[0].name=test-provider",
                "gateway.providers[0].base-url=http://localhost:9999");

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(GatewayProperties.class)
static class TestDependencies {
    @Bean
    WebClient.Builder webClientBuilder() {
        return WebClient.builder();
    }

    @Bean
    MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }

    @Bean
    SemanticDependencyGuard semanticDependencyGuard(
            GatewayProperties properties,
            MeterRegistry meterRegistry) {
        return new SemanticDependencyGuard(properties, meterRegistry);
    }

    @Bean
    SemanticEmbeddingTelemetry semanticEmbeddingTelemetry(MeterRegistry meterRegistry) {
        return new SemanticEmbeddingTelemetry(meterRegistry);
    }
}

@Test
void defaultsToLocalEmbeddingAndInMemoryStore() {
    contextRunner.run(context -> {
        assertThat(context).hasSingleBean(EmbeddingClient.class);
        assertThat(context.getBean(EmbeddingClient.class))
                .isInstanceOf(LocalLexicalEmbeddingClient.class);
        assertThat(context).hasSingleBean(VectorStore.class);
        assertThat(context.getBean(VectorStore.class))
                .isInstanceOf(InMemoryVectorStore.class);
    });
}

@Test
void selectsOpenAiCompatibleEmbedding() {
    contextRunner
            .withPropertyValues(
                    "gateway.cache.semantic.embedding.type=openai-compatible",
                    "gateway.cache.semantic.embedding.base-url=http://localhost:9999/v1",
                    "gateway.cache.semantic.embedding.api-key=test",
                    "gateway.cache.semantic.embedding.model=test-model",
                    "gateway.cache.semantic.embedding.dimensions=2",
                    "gateway.cache.semantic.embedding.space-id=test-space")
            .run(context -> assertThat(context.getBean(EmbeddingClient.class))
                    .isInstanceOf(OpenAiCompatibleEmbeddingClient.class));
}
```

- [ ] **Step 2: Run test and verify duplicate/missing wiring failure**

Run:

```bash
mvn -Dtest=SemanticAdapterConfigurationTest test
```

Expected: FAIL，因为配置类不存在，且旧实现仍依赖组件扫描。

- [ ] **Step 3: Add conditional configuration**

```java
@Configuration(proxyBeanMethods = false)
public class SemanticAdapterConfiguration {

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.embedding",
            name = "type",
            havingValue = "local-lexical",
            matchIfMissing = true)
    EmbeddingClient localEmbeddingClient(GatewayProperties properties) {
        return new LocalLexicalEmbeddingClient(
                properties.getCache().getSemantic().getEmbedding().getDimensions());
    }

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.embedding",
            name = "type",
            havingValue = "openai-compatible")
    EmbeddingClient openAiCompatibleEmbeddingClient(
            GatewayProperties properties,
            WebClient.Builder webClientBuilder,
            SemanticDependencyGuard guard,
            SemanticEmbeddingTelemetry telemetry) {
        return new OpenAiCompatibleEmbeddingClient(
                webClientBuilder,
                properties.getCache().getSemantic().getEmbedding(),
                guard,
                telemetry);
    }

    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.cache.semantic.vector-store",
            name = "type",
            havingValue = "in-memory",
            matchIfMissing = true)
    VectorStore inMemoryVectorStore(GatewayProperties properties, MeterRegistry registry) {
        return new InMemoryVectorStore(properties, registry);
    }
}
```

从 `LocalLexicalEmbeddingClient` 与 `InMemoryVectorStore` 移除 `@Component`/`@Autowired`；构造器保持可测试且由配置类显式调用。

- [ ] **Step 4: Run wiring and demo-profile tests**

Run:

```bash
mvn -Dtest=SemanticAdapterConfigurationTest,SemanticCacheDemoProfileTest test
```

Expected: PASS，本地 Demo 仍绑定本地 Adapter。

- [ ] **Step 5: Commit explicit adapter wiring**

```bash
git add src/main/java/com/llmgateway/config/SemanticAdapterConfiguration.java \
  src/main/java/com/llmgateway/semantic/LocalLexicalEmbeddingClient.java \
  src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java \
  src/test/java/com/llmgateway/config/SemanticAdapterConfigurationTest.java
git commit -m "refactor: 条件化装配语义缓存适配器"
```

---

### Task 6: 通过 GatewayContext 复用查询向量

**Files:**
- Modify: `src/main/java/com/llmgateway/pipeline/GatewayContext.java:18-157`
- Modify: `src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java:103-139`
- Modify: `src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java`
- Modify: `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`

**Interfaces:**
- Consumes: `EmbeddingResult`、`SemanticCacheProbe`、`SemanticCacheQuery`、`GatewayContext`。
- Produces: `Optional<SemanticCacheProbe> GatewayContext.semanticCacheProbe()` 和一次请求只调用一次 Embedding 的完整链路。

- [ ] **Step 1: Write failing Probe reuse tests**

在 `DefaultSemanticCacheTest` 使用 Counting Client：

```java
private static final class CountingEmbeddingClient implements EmbeddingClient {
    private final AtomicInteger calls = new AtomicInteger();
    private final LocalLexicalEmbeddingClient delegate = new LocalLexicalEmbeddingClient(256);

    @Override
    public Mono<EmbeddingResult> embed(String model, String input) {
        calls.incrementAndGet();
        return delegate.embed(model, input);
    }
}

private DefaultSemanticCache cache(
        GatewayProperties properties,
        EmbeddingClient embeddingClient) {
    return new DefaultSemanticCache(
            properties,
            new CanonicalPromptRenderer(new ObjectMapper()),
            embeddingClient,
            new InMemoryVectorStore(Clock.fixed(NOW, ZoneOffset.UTC), 100),
            new SemanticCacheNamespace(),
            Clock.fixed(NOW, ZoneOffset.UTC));
}

private DefaultSemanticCache cache(GatewayProperties properties) {
    return cache(properties, new LocalLexicalEmbeddingClient(256));
}
```

新增测试：

```java
@Test
void semanticMissReusesLookupEmbeddingForStore() {
    CountingEmbeddingClient embeddings = new CountingEmbeddingClient();
    DefaultSemanticCache cache = cache(properties(true), embeddings);
    GatewayContext context = context(request("semantic cache"), "tenant-a");

    StepVerifier.create(cache.lookup(context))
            .assertNext(lookup -> assertThat(lookup.hit()).isFalse())
            .verifyComplete();

    context.providerBackedResponse(true);
    StepVerifier.create(cache.store(context, GatewayResponse.ok(Map.of("answer", "provider"))))
            .verifyComplete();

    assertThat(embeddings.calls).hasValue(1);
    assertThat(context.semanticCacheProbe()).isPresent();
}

@Test
void missingProbeSkipsStoreWithoutEmbeddingCall() {
    CountingEmbeddingClient embeddings = new CountingEmbeddingClient();
    DefaultSemanticCache cache = cache(properties(true), embeddings);
    GatewayContext context = context(request("semantic cache"), "tenant-a");
    context.providerBackedResponse(true);

    StepVerifier.create(cache.store(context, GatewayResponse.ok(Map.of("answer", "provider"))))
            .verifyComplete();

    assertThat(embeddings.calls).hasValue(0);
}

private void populate(
        DefaultSemanticCache cache,
        GatewayContext context,
        Object responseBody) {
    SemanticCacheLookup lookup = cache.lookup(context).block();
    assertThat(lookup).isNotNull();
    assertThat(lookup.hit()).isFalse();
    context.providerBackedResponse(true);
    cache.store(context, GatewayResponse.ok(responseBody)).block();
}
```

把现有两个“直接 `store` 后再 `lookup`”的测试初始化改为：

```java
GatewayContext stored = context(request("gateway semantic cache saves model cost"), "tenant-a");
populate(cache, stored, Map.of("answer", "cached"));
```

这样既保留原有命中、阈值、租户和模型隔离断言，也符合“只有 Lookup 产生 Probe 后才允许写回”的新契约。

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
mvn -Dtest=DefaultSemanticCacheTest test
```

Expected: FAIL，因为 GatewayContext 尚无 Probe，且 Store 会再次调用 Embedding。

- [ ] **Step 3: Add Probe accessors to GatewayContext**

Task 1 已提供稳定 `namespaceHash`；`GatewayContext` 增加：

```java
private SemanticCacheProbe semanticCacheProbe;

public Optional<SemanticCacheProbe> semanticCacheProbe() {
    return Optional.ofNullable(semanticCacheProbe);
}

public void semanticCacheProbe(SemanticCacheProbe semanticCacheProbe) {
    this.semanticCacheProbe = Objects.requireNonNull(
            semanticCacheProbe,
            "semanticCacheProbe");
}

public void clearSemanticCacheProbe() {
    this.semanticCacheProbe = null;
}
```

- [ ] **Step 4: Refactor lookup to create Probe before vector search**

```java
RenderedPrompt rendered = renderer.render(context.request());
GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
String cacheNamespace = namespace.namespace(context);
String namespaceHash = namespace.namespaceHash(context);
String embeddingSpace = semantic.getEmbedding().getSpaceId();

return embeddingClient.embed(semantic.getEmbedding().getModel(), rendered.text())
        .flatMap(embedding -> {
            SemanticCacheProbe probe = new SemanticCacheProbe(
                    rendered,
                    cacheNamespace,
                    namespaceHash,
                    embeddingSpace,
                    embedding);
            context.semanticCacheProbe(probe);
            return vectorStore.search(new SemanticCacheQuery(
                    cacheNamespace,
                    namespaceHash,
                    rendered.version(),
                    embeddingSpace,
                    embedding.vector(),
                    semantic.getTopK()));
        })
        .map(results -> toLookup(
                results,
                rendered.version(),
                embeddingSpace,
                semantic.getThreshold()))
        .doOnError(error -> context.clearSemanticCacheProbe());
```

`toLookup` 保留 Renderer/Space 的防御性过滤和现有 Threshold 行为：

```java
private SemanticCacheLookup toLookup(
        List<ScoredSemanticCacheEntry> results,
        String rendererVersion,
        String embeddingSpace,
        double threshold) {
    return results.stream()
            .filter(result -> rendererVersion.equals(result.entry().rendererVersion()))
            .filter(result -> embeddingSpace.equals(result.entry().embeddingSpace()))
            .findFirst()
            .map(result -> result.similarity() >= threshold
                    ? SemanticCacheLookup.hit(result.entry().responseBody(), result.similarity())
                    : SemanticCacheLookup.miss(result.similarity()))
            .orElseGet(SemanticCacheLookup::miss);
}
```

- [ ] **Step 5: Refactor store to require a compatible Probe**

```java
if (!context.providerBackedResponse() || !isCacheable(context)) {
    return Mono.empty();
}

GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
String expectedNamespace = namespace.namespace(context);
String expectedNamespaceHash = namespace.namespaceHash(context);
String expectedSpace = semantic.getEmbedding().getSpaceId();
Instant createdAt = clock.instant();

return context.semanticCacheProbe()
        .filter(probe -> probe.matches(
                expectedNamespace,
                expectedNamespaceHash,
                CanonicalPromptRenderer.VERSION,
                expectedSpace))
        .map(probe -> vectorStore.upsert(new SemanticCacheEntry(
                probe.renderedPrompt().hash(),
                probe.namespace(),
                probe.namespaceHash(),
                probe.renderedPrompt().hash(),
                probe.renderedPrompt().version(),
                probe.embeddingSpace(),
                probe.embedding().vector(),
                response.body(),
                createdAt,
                createdAt.plus(semantic.getTtl()))))
        .orElseGet(Mono::empty);
```

不得在 Store 分支调用 `renderer.render` 或 `embeddingClient.embed`。

- [ ] **Step 6: Update lookup-error and Stage regression tests**

`DefaultSemanticCacheTest` 增加真实 Probe 清理断言：

```java
@Test
void vectorSearchErrorClearsProbe() {
    VectorStore failingStore = new VectorStore() {
        @Override
        public Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query) {
            return Mono.error(new IllegalStateException("vector unavailable"));
        }

        @Override
        public Mono<Void> upsert(SemanticCacheEntry entry) {
            return Mono.empty();
        }
    };
    GatewayContext context = context(request("semantic cache"), "tenant-a");
    DefaultSemanticCache cache = new DefaultSemanticCache(
            properties(true),
            new CanonicalPromptRenderer(new ObjectMapper()),
            new LocalLexicalEmbeddingClient(256),
            failingStore,
            new SemanticCacheNamespace(),
            Clock.fixed(NOW, ZoneOffset.UTC));

    StepVerifier.create(cache.lookup(context))
            .expectErrorMessage("vector unavailable")
            .verify();

    assertThat(context.semanticCacheProbe()).isEmpty();
}
```

`SemanticCacheStageTest` 保留现有 Fake，并断言 Lookup Error 后 Store Calls 为零、Provider Error 后不写回。Stage 本身不读取 Probe，只保持“Lookup Error 跳过 Store”契约。

- [ ] **Step 7: Run semantic cache and stage tests**

Run:

```bash
mvn -Dtest=DefaultSemanticCacheTest,SemanticCacheStageTest test
```

Expected: PASS。

- [ ] **Step 8: Commit Probe reuse**

```bash
git add src/main/java/com/llmgateway/pipeline/GatewayContext.java \
  src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java \
  src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java \
  src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java
git commit -m "feat: 复用语义缓存查询向量"
```

---

### Task 7: 验证 S5A 回归与安全契约

**Files:**
- Modify only if a failing assertion reveals an S5A regression; do not broaden scope.

**Interfaces:**
- Consumes: 完整 S5A 实现。
- Produces: 可独立交付、仍使用 InMemory VectorStore 的生产 Embedding 能力。

- [ ] **Step 1: Run all semantic and configuration tests**

```bash
mvn -Dtest='com.llmgateway.semantic.*Test,com.llmgateway.config.*Semantic*Test,com.llmgateway.pipeline.stage.SemanticCacheStageTest' test
```

Expected: PASS。

- [ ] **Step 2: Run the complete clean suite**

```bash
mvn clean test
```

Expected: 所有测试 PASS，无 skipped failure；现有测试基线不得减少。

- [ ] **Step 3: Check formatting and accidental secrets**

```bash
git diff --check
if git diff | rg -q 'sk-[A-Za-z0-9._-]{16,}'; then
  echo 'secret-like value found in diff'
  exit 1
fi
```

Expected: 无输出且退出码为 0。不要扫描或打印 `.env` 内容。

- [ ] **Step 4: Inspect dependency and default-config stability**

```bash
mvn -q dependency:tree -Dincludes=io.projectreactor,io.netty,org.springframework.data
git diff -- src/main/resources/application.yml pom.xml
```

Expected: S5A 未增加 Redis Client、Redisson 或 Testcontainers 依赖；默认 `application.yml` 不需要真实 Key。

- [ ] **Step 5: Confirm task commits left a clean worktree**

```bash
git status --short
```

Expected: 无输出。若 Step 1–4 失败，返回引入回归的具体 Task 修复、重跑该 Task 的聚焦测试并修订该 Task 原提交；不要创建笼统的“验证修复”提交。

## S5A Completion Gate

- `EmbeddingClient` 返回不可变 `EmbeddingResult`。
- 百炼兼容请求和响应协议测试通过。
- HTTP 错误、协议错误、超时和 Circuit Breaker 均有确定测试。
- Token 和原生币种成本指标正确，不污染 `gateway.cost.usd`。
- 本地 Adapter 和 Demo 行为保持不变。
- 一次语义未命中加写回只调用一次 Embedding。
- `mvn clean test` 通过后才能进入 S5B。
