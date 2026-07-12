# S5A / S5B Review Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 修复 S5A/S5B 双 Review 确认的可用性、性能和 Redis Schema 问题，使 Draft PR #1 通过全量测试与提交前双 Review。

**Architecture:** 保持现有 SemanticCache/VectorStore 边界，通过 Reactor `Mono.defer` 完成同步异常收口，通过 Record 内部相似度方法消除向量复制。Redis 采用不兼容但可重建的 Schema v2：Key/Index 加版本边界和 Prefix Hash，TAG 使用 Base64URL，并把 Separator/Case 纳入 FT.INFO 与 Fingerprint 校验。

**Tech Stack:** Java 21、Spring Boot 3.3.13、WebFlux/Reactor、Resilience4j 2.2.0、Spring Data Redis Reactive、Redis Stack `7.4.0-v8`、JUnit 5、AssertJ、Reactor Test、Testcontainers、Maven。

## Global Constraints

- 设计基线：`docs/superpowers/specs/2026-07-12-s5-review-fixes-design.md`。
- 不保留或迁移 v1 Redis 语义缓存；不自动删除 v1 Index/Key。
- 不改变精确缓存、Provider 路由、S5C 评测门槛或默认 Demo 行为。
- 每项生产修改必须先有对应 RED 测试，并观察到因目标缺陷而失败。
- 用户要求所有代码提交前完成 Skill Review + `codex review --uncommitted`；因此本计划不创建中间代码 Commit。
- 全量测试和双 Review 通过后仍不自动提交代码，等待用户明确授权。
- 不读取、打印或提交 `.env`。
- 当前工作目录固定为 `/root/projects/llm_gateway/.worktrees/semantic-cache-s5-production`。

---

### Task 1: 将同步 SemanticCache 异常纳入 Fail-Open

**Files:**
- Modify: `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`
- Modify: `src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java:63-65,109-119`

**Interfaces:**
- Consumes: `SemanticCache.lookup(GatewayContext)`、`SemanticCache.store(GatewayContext, GatewayResponse)`。
- Produces: Lookup/Store 同步异常与异步 `Mono.error` 使用相同 Fail-Open 状态机。

- [ ] **Step 1: 增加同步 Lookup/Store 抛错测试**

在 `SemanticCacheStageTest` 增加：

```java
@Test
void synchronousLookupFailureFailsOpenToProvider() {
    SynchronousThrowingSemanticCache semanticCache =
            new SynchronousThrowingSemanticCache(true);
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
            .assertNext(response -> assertThat(response.body())
                    .isEqualTo(Map.of("answer", "provider")))
            .verifyComplete();

    assertThat(providerCalls).hasValue(1);
    assertThat(semanticCache.lookupCalls).hasValue(1);
    assertThat(semanticCache.storeCalls).hasValue(0);
    assertThat(context.semanticLookupResult()).contains("ERROR");
    assertThat(context.semanticBypassReason()).contains("LOOKUP_ERROR");
}

@Test
void synchronousStoreFailureKeepsProviderResponse() {
    SynchronousThrowingSemanticCache semanticCache =
            new SynchronousThrowingSemanticCache(false);
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
            .assertNext(response -> assertThat(response.body())
                    .isEqualTo(Map.of("answer", "provider")))
            .verifyComplete();

    assertThat(providerCalls).hasValue(1);
    assertThat(semanticCache.lookupCalls).hasValue(1);
    assertThat(semanticCache.storeCalls).hasValue(1);
    assertThat(context.semanticStoreResult()).contains("FAILED");
}
```

在测试类末尾、`TestExactCache` 之前增加：

```java
private static final class SynchronousThrowingSemanticCache implements SemanticCache {
    private final boolean throwOnLookup;
    private final AtomicInteger lookupCalls = new AtomicInteger();
    private final AtomicInteger storeCalls = new AtomicInteger();

    private SynchronousThrowingSemanticCache(boolean throwOnLookup) {
        this.throwOnLookup = throwOnLookup;
    }

    @Override
    public boolean isCacheable(GatewayContext context) {
        return true;
    }

    @Override
    public Mono<SemanticCacheLookup> lookup(GatewayContext context) {
        lookupCalls.incrementAndGet();
        if (throwOnLookup) {
            throw new IllegalStateException("synchronous lookup failure");
        }
        return Mono.just(SemanticCacheLookup.miss());
    }

    @Override
    public Mono<Void> store(GatewayContext context, GatewayResponse response) {
        storeCalls.incrementAndGet();
        throw new IllegalStateException("synchronous store failure");
    }
}
```

- [ ] **Step 2: 运行测试并确认 RED**

Run:

```bash
mvn -Dtest=SemanticCacheStageTest#synchronousLookupFailureFailsOpenToProvider+\
synchronousStoreFailureKeepsProviderResponse test
```

Expected: FAIL/ERROR。Lookup 用例在 `stage.handle()` 直接抛 `synchronous lookup failure`；Store 用例收到 `synchronous store failure`，而不是 Provider Response。

- [ ] **Step 3: 使用 `Mono.defer` 做最小修复**

在 `SemanticCacheStage.handle()` 替换 Lookup 调用：

```java
return Mono.defer(() -> semanticCache.lookup(context))
        .materialize()
        .flatMap(signal -> handleLookupSignal(
                context,
                chain,
                signal,
                lookupStartNanos));
```

在 `writeThrough()` 替换 Store 调用：

```java
return Mono.defer(() -> semanticCache.store(context, response))
        .doOnSuccess(ignored -> {
            context.semanticStoreResult("SUCCESS");
            recordStoreDuration(context, "success", storeStartNanos);
        })
        .onErrorResume(ex -> {
            context.semanticStoreResult("FAILED");
            recordStoreDuration(context, "error", storeStartNanos);
            return Mono.empty();
        })
        .thenReturn(response);
```

- [ ] **Step 4: 运行 Stage 测试并确认 GREEN**

Run: `mvn -Dtest=SemanticCacheStageTest test`

Expected: 当前 17 个用例加 2 个新用例全部通过。

- [ ] **Step 5: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0。更新 `.planning/2026-07-12-s5-review-fixes/progress.md` 的 Task 1 RED/GREEN 结果；不执行 `git commit`。

---

### Task 2: 消除 InMemoryVectorStore 锁内向量复制

**Files:**
- Modify: `src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java`
- Modify: `src/main/java/com/llmgateway/semantic/SemanticCacheQuery.java`
- Modify: `src/main/java/com/llmgateway/semantic/SemanticCacheEntry.java`
- Modify: `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java:61-79`

**Interfaces:**
- Consumes: Record 内部不可变向量和 `LocalLexicalEmbeddingClient.cosine(float[], float[])`。
- Produces: 包级 `SemanticCacheQuery.cosineSimilarity(SemanticCacheEntry)`，公共数组访问器继续返回副本。

- [ ] **Step 1: 增加防御性复制与分配预算测试**

在 `InMemoryVectorStoreTest` 增加 import：

```java
import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
```

增加测试：

```java
@Test
void queryAndEntryKeepDefensiveCopies() {
    float[] queryVector = {1, 0};
    float[] entryVector = {1, 0};
    SemanticCacheQuery query = query("tenant-a:deepseek-chat", queryVector, 1);
    SemanticCacheEntry entry = entry(
            "tenant-a:deepseek-chat",
            "entry",
            entryVector,
            NOW.plusSeconds(60));

    queryVector[0] = 0;
    entryVector[0] = 0;
    float[] returnedQuery = query.vector();
    float[] returnedEntry = entry.embedding();
    returnedQuery[0] = 0;
    returnedEntry[0] = 0;

    assertThat(query.vector()).containsExactly(1, 0);
    assertThat(entry.embedding()).containsExactly(1, 0);
}

@Test
void searchDoesNotAllocateVectorCopiesPerCandidate() {
    int dimensions = 1_024;
    int candidates = 2_000;
    InMemoryVectorStore store = new InMemoryVectorStore(
            Clock.fixed(NOW, ZoneOffset.UTC), candidates);
    float[] unit = new float[dimensions];
    unit[0] = 1.0f;
    for (int index = 0; index < candidates; index++) {
        store.upsert(entry(
                "tenant-a:deepseek-chat",
                "entry-" + index,
                unit,
                NOW.plusSeconds(60),
                NOW.plusNanos(index))).block();
    }
    SemanticCacheQuery query = query(
            "tenant-a:deepseek-chat",
            unit,
            3);
    store.search(query).block();

    ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertThat(bean.isThreadAllocatedMemorySupported()).isTrue();
    if (!bean.isThreadAllocatedMemoryEnabled()) {
        bean.setThreadAllocatedMemoryEnabled(true);
    }
    long threadId = Thread.currentThread().threadId();
    long before = bean.getThreadAllocatedBytes(threadId);

    List<ScoredSemanticCacheEntry> results = store.search(query).block();

    long allocated = bean.getThreadAllocatedBytes(threadId) - before;
    assertThat(results).hasSize(3);
    assertThat(allocated).isLessThan(8L * 1_024 * 1_024);
}
```

- [ ] **Step 2: 运行分配测试并确认 RED**

Run: `mvn -Dtest=InMemoryVectorStoreTest#searchDoesNotAllocateVectorCopiesPerCandidate test`

Expected: FAIL，`allocated` 高于 8 MiB；当前每个候选复制 Query 和 Entry 两个 1,024 维数组，理论下限约 16 MiB。

- [ ] **Step 3: 在 Record 内增加无数组泄漏的相似度路径**

在 `SemanticCacheEntry` 增加：

```java
float cosineSimilarity(float[] queryVector) {
    return LocalLexicalEmbeddingClient.cosine(queryVector, embedding);
}
```

在 `SemanticCacheQuery` 增加：

```java
float cosineSimilarity(SemanticCacheEntry entry) {
    return entry.cosineSimilarity(vector);
}
```

在 `InMemoryVectorStore.search()` 的评分处替换为：

```java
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
        query.cosineSimilarity(entry)))
```

- [ ] **Step 4: 运行内存 VectorStore 测试并确认 GREEN**

Run: `mvn -Dtest=InMemoryVectorStoreTest test`

Expected: 现有 7 个用例加 2 个新用例全部通过，分配量低于 8 MiB。

- [ ] **Step 5: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0。记录实际分配字节数；不执行 `git commit`。

---

### Task 3: 统一 Duration 校验并固定 Validator 初始化顺序

**Files:**
- Modify: `src/test/java/com/llmgateway/config/SemanticCacheConfigurationValidatorTest.java`
- Modify: `src/test/java/com/llmgateway/config/SemanticAdapterConfigurationTest.java`
- Modify: `src/test/java/com/llmgateway/config/SemanticRedisAdapterConfigurationTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/SemanticDependencyGuardTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/OpenAiCompatibleEmbeddingClientTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java`
- Modify: `src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java`
- Modify: `src/main/java/com/llmgateway/semantic/SemanticDependencyGuard.java`

**Interfaces:**
- Consumes: `Duration.toMillis()`、Spring Bean 生命周期。
- Produces: 项目级 1ms 下限诊断；Guard 类型安全依赖已完成初始化的 Validator。

- [ ] **Step 1: 增加 TTL、Redis Timeout 与 Breaker Wait 的边界测试**

在 `SemanticCacheConfigurationValidatorTest` 增加 imports：

```java
import java.util.stream.Stream;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThatCode;
```

并增加：

```java
@ParameterizedTest
@MethodSource("invalidMillisecondDurations")
void semanticTtlMustBeAtLeastOneMillisecond(Duration ttl) {
    GatewayProperties properties = validProperties();
    properties.getCache().getSemantic().setTtl(ttl);

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic TTL must be at least 1ms");
}

private static Stream<Duration> invalidMillisecondDurations() {
    return Stream.of(
            (Duration) null,
            Duration.ZERO,
            Duration.ofSeconds(-1),
            Duration.ofNanos(999_999));
}

@Test
void redisTimeoutMustBeAtLeastOneMillisecond() {
    GatewayProperties properties = validRedisProperties();
    properties.getCache().getSemantic().getVectorStore()
            .setTimeout(Duration.ofNanos(999_999));

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic Redis timeout must be at least 1ms");
}

@Test
void circuitBreakerOpenWaitMustBeAtLeastOneMillisecond() {
    GatewayProperties properties = validProperties();
    properties.getCache().getSemantic().getResilience().getEmbedding()
            .setWaitDurationOpen(Duration.ofNanos(999_999));

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic embedding circuit-breaker open wait must be at least 1ms");
}

@Test
void oneMillisecondDurationBoundariesAreAccepted() {
    GatewayProperties properties = validRedisProperties();
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    semantic.setTtl(Duration.ofMillis(1));
    semantic.getVectorStore().setTimeout(Duration.ofMillis(1));
    semantic.getResilience().getEmbedding().setWaitDurationOpen(Duration.ofMillis(1));
    semantic.getResilience().getVectorStore().setWaitDurationOpen(Duration.ofMillis(1));

    assertThatCode(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .doesNotThrowAnyException();
}
```

在 `SemanticAdapterConfigurationTest` 增加：

```java
@Test
void validatesBreakerDurationBeforeConstructingGuard() {
    contextRunner
            .withPropertyValues(
                    "gateway.cache.semantic.resilience.embedding.wait-duration-open=1ns")
            .run(context -> {
                assertThat(context).hasFailed();
                assertThat(context.getStartupFailure())
                        .rootCause()
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessage(
                                "Semantic embedding circuit-breaker open wait must be at least 1ms");
            });
}
```

- [ ] **Step 2: 运行 Validator/Context 测试并确认 RED**

Run:

```bash
mvn -Dtest=SemanticCacheConfigurationValidatorTest,SemanticAdapterConfigurationTest test
```

Expected: 新 Validator 用例失败；Context 用例得到 Resilience4j 的 `waitDurationInOpenState must be at least 1[ms]`，而不是项目消息。

- [ ] **Step 3: 实现安全毫秒下限校验**

在 `SemanticCacheConfigurationValidator.validate()` 的 max entries 校验后增加：

```java
requireAtLeastOneMillisecond(
        semantic.getTtl(),
        "Semantic TTL must be at least 1ms");
```

将 Redis Timeout 校验替换为：

```java
requireAtLeastOneMillisecond(
        vectorStore.getTimeout(),
        "Semantic Redis timeout must be at least 1ms");
```

将 `validateCircuitBreaker()` 的 Wait 校验替换为：

```java
requireAtLeastOneMillisecond(
        circuitBreaker.getWaitDurationOpen(),
        "Semantic " + name + " circuit-breaker open wait must be at least 1ms");
```

增加辅助方法：

```java
private void requireAtLeastOneMillisecond(Duration value, String message) {
    try {
        require(value != null && value.toMillis() >= 1, message);
    } catch (ArithmeticException error) {
        throw new IllegalStateException(message, error);
    }
}
```

并增加 `java.time.Duration` import。

- [ ] **Step 4: 让 Guard 显式依赖 Validator**

将 `SemanticDependencyGuard` 构造器改为：

```java
public SemanticDependencyGuard(
        GatewayProperties properties,
        MeterRegistry meterRegistry,
        SemanticCacheConfigurationValidator validator) {
    Objects.requireNonNull(validator, "validator");
    GatewayProperties.SemanticResilience resilience =
            properties.getCache().getSemantic().getResilience();
    circuitBreakers.put(
            SemanticDependency.EMBEDDING,
            createBreaker(
                    SemanticDependency.EMBEDDING,
                    resilience.getEmbedding(),
                    meterRegistry));
    circuitBreakers.put(
            SemanticDependency.VECTOR_STORE,
            createBreaker(
                    SemanticDependency.VECTOR_STORE,
                    resilience.getVectorStore(),
                    meterRegistry));
}
```

增加 imports：

```java
import com.llmgateway.config.SemanticCacheConfigurationValidator;
import java.util.Objects;
```

在两个 Context Test 的 `semanticDependencyGuard` Bean 方法增加 Validator 参数：

```java
@Bean
SemanticDependencyGuard semanticDependencyGuard(
        GatewayProperties properties,
        MeterRegistry meterRegistry,
        SemanticCacheConfigurationValidator validator) {
    return new SemanticDependencyGuard(properties, meterRegistry, validator);
}
```

`SemanticRedisAdapterConfigurationTest.TestDependencies` 目前没有 Validator Bean；增加：

```java
@Bean
SemanticCacheConfigurationValidator semanticCacheConfigurationValidator(
        GatewayProperties properties) {
    return new SemanticCacheConfigurationValidator(properties);
}
```

所有直接构造 Guard 的测试统一使用：

```java
new SemanticDependencyGuard(
        properties,
        registry,
        new SemanticCacheConfigurationValidator(properties))
```

涉及的直接调用文件已列在本 Task 的 Files 中；用 `rg -n "new SemanticDependencyGuard" src/main src/test` 确认没有遗漏。

- [ ] **Step 5: 运行相关测试并确认 GREEN**

Run:

```bash
mvn -Dtest=SemanticCacheConfigurationValidatorTest,SemanticAdapterConfigurationTest,\
SemanticRedisAdapterConfigurationTest,SemanticDependencyGuardTest,\
OpenAiCompatibleEmbeddingClientTest,RedisStackVectorStoreIntegrationTest test
```

Expected: 全部通过，Context 的首个根因消息来自项目 Validator。

- [ ] **Step 6: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0；不执行 `git commit`。

---

### Task 4: 禁用态跳过 Redis 初始化并拒绝非零 DB

**Files:**
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisVectorIndexInitializerTest.java`
- Modify: `src/test/java/com/llmgateway/config/RedisSearchClientConfigurationTest.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexLifecycle.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexInitializer.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexManager.java`
- Modify: `src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java`

**Interfaces:**
- Consumes: `GatewayProperties.Semantic.enabled`、`RedisProperties` / `RedisURI.database`。
- Produces: 可替换的生产生命周期边界；禁用态零 FT 调用；所有 Redis Search URI 固定 DB 0。

- [ ] **Step 1: 增加 Initializer 禁用/启用行为测试**

创建 `RedisVectorIndexInitializerTest.java`：

```java
package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import com.llmgateway.config.SemanticCacheConfigurationValidator;
import com.llmgateway.semantic.SemanticDependencyGuard;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisVectorIndexInitializerTest {

    @Test
    void disabledSemanticCacheSkipsIndexInitialization() {
        GatewayProperties properties = properties(false);
        AtomicInteger calls = new AtomicInteger();
        RedisVectorIndexInitializer initializer = new RedisVectorIndexInitializer(
                () -> {
                    calls.incrementAndGet();
                    return Mono.error(new RedisSchemaMismatchException("mismatch"));
                },
                guard(properties),
                properties);

        initializer.run(null);

        assertThat(calls).hasValue(0);
    }

    @Test
    void enabledSemanticCacheStillPropagatesSchemaMismatch() {
        GatewayProperties properties = properties(true);
        AtomicInteger calls = new AtomicInteger();
        RedisVectorIndexInitializer initializer = new RedisVectorIndexInitializer(
                () -> {
                    calls.incrementAndGet();
                    return Mono.error(new RedisSchemaMismatchException("mismatch"));
                },
                guard(properties),
                properties);

        assertThatThrownBy(() -> initializer.run(null))
                .isInstanceOf(RedisSchemaMismatchException.class)
                .hasMessage("mismatch");
        assertThat(calls).hasValue(1);
    }

    private GatewayProperties properties(boolean enabled) {
        GatewayProperties properties = new GatewayProperties();
        properties.getCache().getSemantic().setEnabled(enabled);
        return properties;
    }

    private SemanticDependencyGuard guard(GatewayProperties properties) {
        return new SemanticDependencyGuard(
                properties,
                new SimpleMeterRegistry(),
                new SemanticCacheConfigurationValidator(properties));
    }
}
```

- [ ] **Step 2: 将 DB 0 成功与非零 DB 拒绝写成测试**

把 `buildsStandaloneUriWithDatabaseCredentialsAndSsl()` 改名为 `buildsStandaloneDatabaseZeroUriWithCredentialsAndSsl()`，将 `redis.setDatabase(3)` 与断言改为 `0`。

增加：

```java
@Test
void rejectsNonzeroDatabaseFromPropertiesAndUrl() {
    RedisProperties configured = new RedisProperties();
    configured.setDatabase(3);

    assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(configured))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic Redis Search requires database 0");

    RedisProperties url = new RedisProperties();
    url.setUrl("redis://localhost:6379/3");

    assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(url))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic Redis Search requires database 0");
}
```

- [ ] **Step 3: 运行测试并确认 RED**

Run:

```bash
mvn -Dtest=RedisVectorIndexInitializerTest,RedisSearchClientConfigurationTest test
```

Expected: Initializer 的测试构造器不存在；DB 3 两条路径仍被接受。

- [ ] **Step 4: 增加生产生命周期边界和 enabled 早退**

创建 `RedisVectorIndexLifecycle.java`：

```java
package com.llmgateway.semantic.redis;

import reactor.core.publisher.Mono;

@FunctionalInterface
public interface RedisVectorIndexLifecycle {
    Mono<Void> ensureReady();
}
```

让 `RedisVectorIndexManager` 实现该生产接口：

```java
public final class RedisVectorIndexManager implements RedisVectorIndexLifecycle {
```

将 Initializer 的 Manager 字段与构造器参数改为接口，并保存 enabled 快照：

```java
private final RedisVectorIndexLifecycle lifecycle;
private final SemanticDependencyGuard guard;
private final boolean enabled;
private final Duration timeout;

public RedisVectorIndexInitializer(
        RedisVectorIndexLifecycle lifecycle,
        SemanticDependencyGuard guard,
        GatewayProperties properties) {
    this.lifecycle = lifecycle;
    this.guard = guard;
    this.enabled = properties.getCache().getSemantic().isEnabled();
    this.timeout = properties.getCache().getSemantic().getVectorStore().getTimeout();
}
```

`run()` 开头与 Guard 调用改为：

```java
if (!enabled) {
    return;
}
try {
    guard.execute(
                    SemanticDependency.VECTOR_STORE,
                    timeout,
                    lifecycle::ensureReady)
            .block(timeout.plusSeconds(1));
```

- [ ] **Step 5: 在 URI 两条路径统一校验 DB 0**

URL 路径在拓扑校验后增加：

```java
requireDatabaseZero(uri.getDatabase());
```

Host/Port 路径在创建 Builder 前增加：

```java
requireDatabaseZero(properties.getDatabase());
```

增加：

```java
private static void requireDatabaseZero(int database) {
    if (database != 0) {
        throw new IllegalStateException(
                "Semantic Redis Search requires database 0");
    }
}
```

- [ ] **Step 6: 运行测试并确认 GREEN**

Run:

```bash
mvn -Dtest=RedisVectorIndexInitializerTest,RedisSearchClientConfigurationTest,\
SemanticRedisAdapterConfigurationTest test
```

Expected: 全部通过；禁用态 Lifecycle 零调用，DB 3 两条路径均失败。

- [ ] **Step 7: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0；不执行 `git commit`。

---

### Task 5: 建立隔离的 Redis Schema v2 Key 与 TAG Codec

**Files:**
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactoryTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisTagValueCodecTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisVectorSchemaTest.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactory.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisTagValueCodec.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisVectorSchema.java`

**Interfaces:**
- Consumes: 标准化 Key Prefix、Space ID、UTF-8 TAG 值。
- Produces: v2 Key/Index 身份；`RedisTagValueCodec.encode(String)`。

- [ ] **Step 1: 将 Key Factory 契约改为 v2 并增加 Prefix 隔离测试**

在现有 Key Factory 测试中计算：

```java
String prefixHash = RedisSemanticCacheKeyFactory.sha256("llmgw:semantic")
        .substring(0, 16);
```

将期望值改为：

```java
assertThat(keys.indexName()).isEqualTo(
        "llmgw-semantic-" + prefixHash + "-" + keys.spaceHash() + "-v2");
assertThat(keys.indexPrefix()).isEqualTo(
        "llmgw:semantic:v2:" + keys.spaceHash() + ":entry:");
assertThat(keys.entryKey(namespaceHash, promptHash)).isEqualTo(
        "llmgw:semantic:v2:" + keys.spaceHash()
                + ":entry:{" + namespaceHash + "}:" + promptHash);
assertThat(keys.namespaceEntriesKey(namespaceHash)).isEqualTo(
        "llmgw:semantic:v2:" + keys.spaceHash()
                + ":namespace:{" + namespaceHash + "}:entries");
assertThat(keys.schemaKey()).isEqualTo(
        "llmgw:semantic:v2:" + keys.spaceHash() + ":schema");
```

增加：

```java
@Test
void differentKeyPrefixesProduceDifferentV2IndexNames() {
    RedisSemanticCacheKeyFactory production =
            new RedisSemanticCacheKeyFactory("prod:semantic", "same-space-v1");
    RedisSemanticCacheKeyFactory staging =
            new RedisSemanticCacheKeyFactory("staging:semantic", "same-space-v1");

    assertThat(production.spaceHash()).isEqualTo(staging.spaceHash());
    assertThat(production.indexPrefix()).isNotEqualTo(staging.indexPrefix());
    assertThat(production.indexName()).isNotEqualTo(staging.indexName());
    assertThat(production.indexName()).endsWith("-v2");
    assertThat(staging.indexName()).endsWith("-v2");
}
```

- [ ] **Step 2: 创建完整的 Schema v2 Fingerprint 契约测试**

创建 `RedisVectorSchemaTest.java`：

```java
package com.llmgateway.semantic.redis;

import com.llmgateway.config.GatewayProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisVectorSchemaTest {

    @Test
    void fingerprintsCompleteV2SchemaContract() {
        GatewayProperties.Semantic semantic =
                new GatewayProperties().getCache().getSemantic();
        semantic.getVectorStore().setKeyPrefix("llmgw:semantic:");
        semantic.getEmbedding().setSpaceId("qwen-text-embedding-v4-1024-v1");
        semantic.getEmbedding().setDimensions(1_024);
        RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
                "llmgw:semantic:",
                "qwen-text-embedding-v4-1024-v1");

        RedisVectorSchema schema = RedisVectorSchema.from(semantic);
        String canonical = String.join("\n",
                "schema-version=2",
                "on=HASH",
                "prefix=" + keys.indexPrefix(),
                "namespace_hash=TAG,SEPARATOR_COMMA,CASESENSITIVE,RAW_SHA256",
                "renderer_version=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
                "embedding_space=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
                "vector=HNSW,FLOAT32,1024,COSINE");

        assertThat(schema.indexName()).endsWith("-v2");
        assertThat(schema.indexPrefix()).startsWith("llmgw:semantic:v2:");
        assertThat(schema.fingerprint())
                .isEqualTo(RedisSemanticCacheKeyFactory.sha256(canonical));
    }
}
```

运行 Key/Schema Tests 并确认 RED：

```bash
mvn -Dtest=RedisSemanticCacheKeyFactoryTest,RedisVectorSchemaTest test
```

Expected: v1 Key/Index 断言失败，Prefix 隔离失败，Schema v2 fingerprint 失败。

- [ ] **Step 3: 创建 TAG Codec 测试**

创建 `RedisTagValueCodecTest.java`：

```java
package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisTagValueCodecTest {

    @Test
    void roundTripsCommaCaseAndUnicodeWithoutSeparator() {
        String value = "Provider,Model-中文-v1";

        String encoded = RedisTagValueCodec.encode(value);

        assertThat(encoded).doesNotContain(",");
        assertThat(encoded).matches("[A-Za-z0-9_-]+");
        assertThat(new String(
                        Base64.getUrlDecoder().decode(encoded),
                        StandardCharsets.UTF_8))
                .isEqualTo(value);
    }

    @Test
    void preservesCaseDistinctValues() {
        assertThat(RedisTagValueCodec.encode("ModelA"))
                .isNotEqualTo(RedisTagValueCodec.encode("modela"));
    }
}
```

- [ ] **Step 4: 运行 Codec 测试并确认 RED**

Run:

```bash
mvn -Dtest=RedisTagValueCodecTest test
```

Expected: Codec 类不存在，testCompile 失败。Key/Schema 的行为 RED 已由上一步独立保留，不被编译错误遮蔽。

- [ ] **Step 5: 实现 v2 Key Factory**

在 `RedisSemanticCacheKeyFactory` 增加：

```java
private static final String SCHEMA_VERSION = "v2";

private final String keyPrefix;
private final String prefixHash;
private final String spaceHash;
```

构造器赋值：

```java
this.keyPrefix = keyPrefix.replaceFirst(":+$", "");
this.prefixHash = sha256(this.keyPrefix).substring(0, 16);
this.spaceHash = sha256(spaceId).substring(0, 16);
```

替换 Key 方法：

```java
public String entryKey(String namespaceHash, String promptHash) {
    requireHash(namespaceHash);
    requireHash(promptHash);
    return indexPrefix() + "{" + namespaceHash + "}:" + promptHash;
}

public String namespaceEntriesKey(String namespaceHash) {
    requireHash(namespaceHash);
    return versionedPrefix()
            + ":namespace:{" + namespaceHash + "}:entries";
}

public String indexName() {
    return "llmgw-semantic-" + prefixHash + "-" + spaceHash + "-v2";
}

public String indexPrefix() {
    return versionedPrefix() + ":entry:";
}

public String schemaKey() {
    return versionedPrefix() + ":schema";
}

private String versionedPrefix() {
    return keyPrefix + ":" + SCHEMA_VERSION + ":" + spaceHash;
}
```

- [ ] **Step 6: 实现 Base64URL Encoder**

创建 `RedisTagValueCodec.java`：

```java
package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;

public final class RedisTagValueCodec {
    private RedisTagValueCodec() {
    }

    public static String encode(String value) {
        Objects.requireNonNull(value, "value");
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
}
```

- [ ] **Step 7: 将 Vector Schema Fingerprint 升为 v2**

把 `RedisVectorSchema.from()` 的 canonical 内容替换为：

```java
String canonical = String.join("\n",
        "schema-version=2",
        "on=HASH",
        "prefix=" + keys.indexPrefix(),
        "namespace_hash=TAG,SEPARATOR_COMMA,CASESENSITIVE,RAW_SHA256",
        "renderer_version=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
        "embedding_space=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1",
        "vector=HNSW,FLOAT32," + dimensions + ",COSINE");
```

- [ ] **Step 8: 运行 Unit Tests 并确认 GREEN**

Run:

```bash
mvn -Dtest=RedisSemanticCacheKeyFactoryTest,RedisTagValueCodecTest,RedisVectorSchemaTest test
```

Expected: 全部通过。

- [ ] **Step 9: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0；不执行 `git commit`。

---

### Task 6: 创建并严格校验 Redis TAG Schema v2

**Files:**
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisIndexInfoParserTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisVectorIndexManagerIntegrationTest.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisIndexAttribute.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisIndexInfoParser.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexManager.java`

**Interfaces:**
- Consumes: Redis Stack `FT.INFO attributes`。
- Produces: 规范化 TAG Separator/Case 属性；错误 Schema 启动失败。

- [ ] **Step 1: 扩展 Parser 测试数据与断言**

把 `namespace_hash` 属性测试数据改为：

```java
List.of(bytes("identifier"), bytes("namespace_hash"),
        bytes("attribute"), bytes("namespace_hash"),
        bytes("type"), bytes("TAG"),
        bytes("SEPARATOR"), bytes(","),
        bytes("flags"), List.of(bytes("CASESENSITIVE")))
```

在解析断言中增加：

```java
assertThat(info.attributes().get("namespace_hash"))
        .extracting(
                RedisIndexAttribute::type,
                RedisIndexAttribute::tagSeparator,
                RedisIndexAttribute::caseSensitive)
        .containsExactly("TAG", ",", true);
```

另增加 RESP2 真实形态回归：attribute 的 `SEPARATOR` 对后直接以 standalone `CASESENSITIVE` 结尾，并断言能规范化为 `caseSensitive=true`；同时断言其他奇数尾标记或 scalar `flags` 仍返回 `RedisSearchFailure.PROTOCOL`。

- [ ] **Step 2: 增加真实错误 TAG Schema 集成测试**

在 `RedisVectorIndexManagerIntegrationTest` 增加 imports：

```java
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
```

增加：

```java
@Test
void rejectsExistingIndexWithWrongTagSeparator() {
    RedisVectorSchema schema = schema(4, true);
    StepVerifier.create(commands.executeStatus(
                    RedisSearchCommand.FT_CREATE,
                    ascii(
                            schema.indexName(),
                            "ON", "HASH",
                            "PREFIX", "1", schema.indexPrefix(),
                            "SCHEMA",
                            "namespace_hash", "TAG", "SEPARATOR", ";", "CASESENSITIVE",
                            "renderer_version", "TAG", "SEPARATOR", ";", "CASESENSITIVE",
                            "embedding_space", "TAG", "SEPARATOR", ";", "CASESENSITIVE",
                            "vector", "VECTOR", "HNSW", "6",
                            "TYPE", "FLOAT32",
                            "DIM", "4",
                            "DISTANCE_METRIC", "COSINE")))
            .expectNext("OK")
            .verifyComplete();

    StepVerifier.create(manager(schema).ensureReady())
            .expectErrorSatisfies(error -> assertThat(error)
                    .isInstanceOf(RedisSchemaMismatchException.class)
                    .hasMessageContaining("namespace_hash"))
            .verify();
}

@Test
void rejectsExistingIndexWithoutCaseSensitiveTags() {
    RedisVectorSchema schema = schema(4, true);
    StepVerifier.create(commands.executeStatus(
                    RedisSearchCommand.FT_CREATE,
                    ascii(
                            schema.indexName(),
                            "ON", "HASH",
                            "PREFIX", "1", schema.indexPrefix(),
                            "SCHEMA",
                            "namespace_hash", "TAG", "SEPARATOR", ",",
                            "renderer_version", "TAG", "SEPARATOR", ",",
                            "embedding_space", "TAG", "SEPARATOR", ",",
                            "vector", "VECTOR", "HNSW", "6",
                            "TYPE", "FLOAT32",
                            "DIM", "4",
                            "DISTANCE_METRIC", "COSINE")))
            .expectNext("OK")
            .verifyComplete();

    StepVerifier.create(manager(schema).ensureReady())
            .expectErrorSatisfies(error -> assertThat(error)
                    .isInstanceOf(RedisSchemaMismatchException.class)
                    .hasMessageContaining("namespace_hash.case_sensitive"))
            .verify();
}

private List<byte[]> ascii(String... values) {
    return Arrays.stream(values)
            .map(value -> value.getBytes(StandardCharsets.UTF_8))
            .toList();
}
```

- [ ] **Step 3: 运行测试并确认 RED**

Run:

```bash
mvn -Dtest=RedisIndexInfoParserTest,RedisVectorIndexManagerIntegrationTest test
```

Expected: 先独立运行 Manager Integration，错误 Case Index 被旧 Manager 接受，带 CASESENSITIVE 的真实 RESP2 奇数 attribute 被旧 Parser 报 PROTOCOL；随后 Parser Accessor 测试因方法不存在而 testCompile 失败。

- [ ] **Step 4: 扩展 RedisIndexAttribute 与 Parser**

将 Record 改为：

```java
public record RedisIndexAttribute(
        String name,
        String type,
        String tagSeparator,
        boolean caseSensitive,
        String algorithm,
        String dataType,
        Integer dimensions,
        String distanceMetric) {
}
```

Parser 构造属性前先在 attribute 边界规范化 RESP2 standalone flag：

```java
Map<String, Object> values = attributePairs(list(rawAttribute));
```

增加：

```java
private Map<String, Object> attributePairs(List<?> values) {
    if (values.size() % 2 == 0) {
        return pairs(values);
    }
    Object flag = values.getLast();
    if (!"CASESENSITIVE".equalsIgnoreCase(text(flag))) {
        throw protocol(null);
    }
    Map<String, Object> result = pairs(values.subList(0, values.size() - 1));
    if (result.containsKey("flags")) {
        throw protocol(null);
    }
    result.put("flags", List.of(flag));
    return result;
}
```

Parser 构造属性改为：

```java
attributes.put(name, new RedisIndexAttribute(
        name,
        optionalText(values.get("type")),
        optionalRawText(values.get("separator")),
        hasFlag(values.get("flags"), "CASESENSITIVE"),
        optionalText(values.get("algorithm")),
        optionalText(values.get("data_type")),
        optionalInt(values.get("dim")),
        optionalText(values.get("distance_metric"))));
```

增加：

```java
private String optionalRawText(Object value) {
    return value == null ? null : text(value);
}

private boolean hasFlag(Object value, String expected) {
    if (value == null) {
        return false;
    }
    return list(value).stream()
            .map(this::text)
            .anyMatch(flag -> expected.equalsIgnoreCase(flag));
}
```

- [ ] **Step 5: 显式创建并校验 TAG Schema v2**

`requireTag()` 改为：

```java
private void requireTag(RedisIndexInfo info, String field) {
    RedisIndexAttribute attribute = info.attributes().get(field);
    require(attribute != null && "TAG".equalsIgnoreCase(attribute.type()), field);
    require(",".equals(attribute.tagSeparator()), field + ".separator");
    require(attribute.caseSensitive(), field + ".case_sensitive");
}
```

`createArguments()` 的 TAG 部分改为：

```java
"namespace_hash", "TAG", "SEPARATOR", ",", "CASESENSITIVE",
"renderer_version", "TAG", "SEPARATOR", ",", "CASESENSITIVE",
"embedding_space", "TAG", "SEPARATOR", ",", "CASESENSITIVE",
```

`expectedMetadata()` 将：

```java
"field_version", "2",
```

- [ ] **Step 6: 运行 Parser/Manager 测试并确认 GREEN**

Run:

```bash
mvn -Dtest=RedisIndexInfoParserTest,RedisVectorIndexManagerIntegrationTest test
```

Expected: Unit 与 Testcontainers 集成测试全部通过。

- [ ] **Step 7: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0；不执行 `git commit`。

---

### Task 7: 在 Redis Writer/Search 边界使用安全 TAG 编码

**Files:**
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriterIntegrationTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriter.java`
- Modify: `src/main/java/com/llmgateway/semantic/redis/RedisStackVectorStore.java`

**Interfaces:**
- Consumes: `RedisTagValueCodec.encode(String)`。
- Produces: 任意逗号、大小写和 Unicode Renderer/Space 值可写入并精确查询。

- [ ] **Step 1: 让 Writer 测试要求编码后的 TAG 字段**

将 `writesOnlyHashedMetadataAndBinaryPayload()` 重命名为 `writesOnlyEncodedMetadataAndBinaryPayload()`，并增加：

```java
assertThat(utf8Field(fields, "renderer_version"))
        .isEqualTo(RedisTagValueCodec.encode(entry.rendererVersion()));
assertThat(utf8Field(fields, "embedding_space"))
        .isEqualTo(RedisTagValueCodec.encode(entry.embeddingSpace()));
assertThat(utf8Field(fields, "embedding_space"))
        .isNotEqualTo(entry.embeddingSpace());
```

- [ ] **Step 2: 让 Store 集成测试统一使用特殊 Space ID**

把 `RedisStackVectorStoreIntegrationTest` 的常量改为：

```java
private static final String SPACE = "Provider,Model-中文-v1";
```

现有写入、隔离和查询用例会共同验证逗号、大小写与 Unicode。

- [ ] **Step 3: 运行 Writer/Store 测试并确认 RED**

Run:

```bash
mvn -Dtest=RedisSemanticCacheWriterIntegrationTest,RedisStackVectorStoreIntegrationTest test
```

Expected: Writer 仍保存原始 TAG；Store 对包含逗号的 Space 查询无法命中。

- [ ] **Step 4: 在 Writer 参数边界编码 TAG**

`RedisSemanticCacheWriter.arguments()` 改为：

```java
private List<byte[]> arguments(SemanticCacheEntry entry) throws JsonProcessingException {
    return List.of(
            bytes(entry.namespaceHash()),
            bytes(entry.promptHash()),
            bytes(RedisTagValueCodec.encode(entry.rendererVersion())),
            bytes(RedisTagValueCodec.encode(entry.embeddingSpace())),
            vectorCodec.encode(entry.embedding(), schema.dimensions()),
            objectMapper.writeValueAsBytes(entry.responseBody()),
            bytes(Long.toString(entry.createdAt().toEpochMilli())),
            bytes(Long.toString(ttl.toMillis())),
            bytes(Integer.toString(maxEntries)));
}
```

- [ ] **Step 5: 在 Search Filter 和返回校验边界编码 TAG**

在 `RedisStackVectorStore.searchArguments()` 预先计算：

```java
String encodedRenderer = RedisTagValueCodec.encode(query.rendererVersion());
String encodedSpace = RedisTagValueCodec.encode(query.embeddingSpace());
```

Filter 改为：

```java
String filter = "(@namespace_hash:{"
        + RedisTagEscaper.escape(query.namespaceHash())
        + "} @renderer_version:{"
        + RedisTagEscaper.escape(encodedRenderer)
        + "} @embedding_space:{"
        + RedisTagEscaper.escape(encodedSpace)
        + "})=>[KNN " + query.topK()
        + " @vector $query_vector AS vector_distance]";
```

`toEntries()` 的校验改为：

```java
requireEquals(
        fields,
        "renderer_version",
        RedisTagValueCodec.encode(query.rendererVersion()));
requireEquals(
        fields,
        "embedding_space",
        RedisTagValueCodec.encode(query.embeddingSpace()));
```

候选对象继续使用：

```java
query.rendererVersion(),
query.embeddingSpace(),
```

- [ ] **Step 6: 运行 Redis 相关测试并确认 GREEN**

Run:

```bash
mvn -Dtest=RedisTagValueCodecTest,RedisSemanticCacheKeyFactoryTest,\
RedisIndexInfoParserTest,RedisVectorIndexManagerIntegrationTest,\
RedisSemanticCacheWriterIntegrationTest,RedisStackVectorStoreIntegrationTest test
```

Expected: 所有 Unit/Testcontainers 用例通过，特殊 Space 能写入并命中。

- [ ] **Step 7: 记录检查点，不提交**

Run: `git diff --check`

Expected: exit 0；不执行 `git commit`。

---

### Task 8: 全量验证、清理规划工件并执行双 Review

**Files:**
- Modify only if Review finds issues: files changed in Tasks 1-7 and their tests
- Delete before real `/review`: `.planning/.active_plan`
- Delete before real `/review`: `.planning/2026-07-12-s5-review-fixes/task_plan.md`
- Delete before real `/review`: `.planning/2026-07-12-s5-review-fixes/findings.md`
- Delete before real `/review`: `.planning/2026-07-12-s5-review-fixes/progress.md`

**Interfaces:**
- Consumes: Tasks 1-7 的未提交 Diff。
- Produces: 206+ 全量测试通过、无 Review 阻断、可等待用户授权提交的代码状态。

- [ ] **Step 1: 运行所有聚焦测试**

Run:

```bash
mvn -Dtest=SemanticCacheStageTest,InMemoryVectorStoreTest,\
SemanticCacheConfigurationValidatorTest,SemanticAdapterConfigurationTest,\
SemanticRedisAdapterConfigurationTest,SemanticDependencyGuardTest,\
OpenAiCompatibleEmbeddingClientTest,RedisVectorIndexInitializerTest,\
RedisSearchClientConfigurationTest,RedisSemanticCacheKeyFactoryTest,\
RedisTagValueCodecTest,RedisIndexInfoParserTest,\
RedisVectorIndexManagerIntegrationTest,RedisSemanticCacheWriterIntegrationTest,\
RedisStackVectorStoreIntegrationTest test
```

Expected: 全部通过，0 failures，0 errors。

- [ ] **Step 2: 运行完整 Maven 门禁**

Run: `mvn clean test`

Expected: 现有 206 个测试加本计划新增测试全部通过，`BUILD SUCCESS`。

- [ ] **Step 3: 验证 Diff 与敏感文件边界**

Run:

```bash
git diff --check
git status -sb
git diff --stat
git diff --name-only
```

Expected:

- `git diff --check` exit 0；
- `.env` 不在 Diff/Status；
- 只有设计批准状态、实施计划、Tasks 1-7 的源码和测试发生变化；
- 没有生成的 `target/`、日志或临时容器文件进入 Git。

- [ ] **Step 4: 将规划结果归档并删除 `.planning` 工件**

先把最终测试/决策写入 `.superpowers/sdd/s5-review-fixes/` 审计文件，再使用 `apply_patch` 删除本计划列出的 4 个 `.planning` 文件。

Run: `git status -sb`

Expected: `.planning/` 不再出现在 Status，真实 `/review` 只看到产品 Diff。

- [ ] **Step 5: 执行独立 Skill Review**

使用 `superpowers:requesting-code-review`，向独立 Reviewer 提供：

- 基线：开始 Task 1 前的文档计划 Commit（执行前用 `git rev-parse HEAD` 记录到审计文件）；
- 设计：`docs/superpowers/specs/2026-07-12-s5-review-fixes-design.md`；
- 实施计划：本文件；
- 完整未提交 Diff；
- 全量测试结果。

Expected: 无 Critical / Important。若有，回到对应 Task 写 RED 测试、修复、复测，并从 Step 1 重跑。

- [ ] **Step 6: 执行真正的 Codex `/review`**

Run:

```bash
codex review --uncommitted --title "S5A/S5B 双 Review 修复"
```

Expected: 无 P0 / P1 / P2。若有，回到对应 Task 写 RED 测试、修复、复测，并重新执行两层 Review。

- [ ] **Step 7: 最终验证并交付待提交状态**

Run:

```bash
mvn clean test
git diff --check
git status -sb
```

Expected: 全量测试成功、Diff 合法、无临时工件；向用户报告修改、测试和两层 Review 结论。不得执行 `git commit`，等待用户单独授权。
