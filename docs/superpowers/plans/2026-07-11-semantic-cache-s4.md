# 语义缓存 S4 演示与证据实施计划

> **面向 Agent 工作者：**执行本计划时必须使用 `superpowers:subagent-driven-development`（推荐）或 `superpowers:executing-plans`，并按任务逐项完成。步骤使用复选框（`- [ ]`）跟踪。

**目标：**完成无需外部模型密钥的语义缓存演示、可重复压测、Prometheus/Grafana 证据和简历可用的性能报告。

**架构：**保持生产默认语义缓存关闭，新增独立 `semantic-cache-demo` Profile 和独立压测脚本。先补齐最佳候选相似度与本地向量条目数量指标，再通过“种子未命中 → 等价提示词命中 → 显式绕过”的确定性流程证明延迟和成本收益。

**技术栈：**Java 21、Spring Boot 3.3、WebFlux/Reactor、Micrometer、Prometheus、Grafana、JUnit 5、AssertJ、Bash、Maven。

## 全局约束

- 不引入新的 Maven 依赖。
- 不接入真实 Embedding 服务或外部向量数据库。
- 不改变默认 `gateway.cache.semantic.enabled=false`。
- 不暴露提示词、向量或租户名称为指标标签。
- 本地词法 Embedding 与 Mock Provider 数据必须明确标注为演示数据。
- 精确缓存与现有 `scripts/benchmark-cache-cost.sh` 行为保持不变。
- 所有生产代码变更先写失败测试，再写最小实现。
- 未经用户明确要求不创建 Git commit。

---

## 文件结构

- 修改 `src/main/java/com/llmgateway/semantic/SemanticCacheLookup.java`
  - 让未命中结果也能携带最佳候选相似度。
- 修改 `src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java`
  - 在模型和渲染版本过滤后保留最佳候选，并按阈值返回命中或未命中。
- 修改 `src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java`
  - 记录相似度 Distribution Summary，并为查询与写入 Timer 发布 Histogram。
- 修改 `src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java`
  - 从配置读取每命名空间容量，并注册有效条目 Gauge。
- 新建 `src/main/resources/application-semantic-cache-demo.yml`
  - 提供双租户、精确缓存、语义缓存、计价 Mock Provider 的演示配置。
- 新建 `scripts/benchmark-semantic-cache.sh`
  - 执行契约校验、并发阶段、指标差分和报告生成。
- 修改 `observability/grafana/dashboards/llm-gateway-overview.json`
  - 增加六个语义缓存面板。
- 修改 `README.md`
  - 增加手工演示和自动压测说明。
- 修改 `docs/design/semantic-cache-design.md`
  - 更新 S1-S4 实现状态。
- 新建 `docs/performance/latest-semantic-cache-report.md`
  - 保存一次经过验证的本地演示结果。

---

### 任务 1：保留最佳候选相似度

**文件：**
- 修改：`src/main/java/com/llmgateway/semantic/SemanticCacheLookup.java:3`
- 修改：`src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java:104`
- 测试：`src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java:64`

**接口：**
- 输入：`VectorStore.search(String namespace, float[] vector, int topK)` 返回的有序候选。
- 输出：保留现有 `SemanticCacheLookup.miss()`，新增 `SemanticCacheLookup.miss(float similarity)`。
- 约束：只有相同 renderer version 与 embedding model 的候选才可贡献相似度。

- [ ] **步骤 1：写入低于阈值候选的失败测试**

将 `lookupMissesWhenTopSimilarityIsBelowThreshold` 的断言改为：

```java
StepVerifier.create(cache.lookup(context(request("weather forecast tomorrow rain"), "tenant-a")))
        .assertNext(lookup -> {
            assertThat(lookup.hit()).isFalse();
            assertThat(lookup.cached()).isNull();
            assertThat(lookup.similarity()).isNotNull();
            assertThat(lookup.similarity()).isLessThan(0.95f);
        })
        .verifyComplete();
```

在跨租户与跨模型断言中补充：

```java
assertThat(lookup.hit()).isFalse();
assertThat(lookup.similarity()).isNull();
```

- [ ] **步骤 2：运行测试确认 RED**

运行：

```bash
mvn -Dtest=DefaultSemanticCacheTest test
```

预期：`lookupMissesWhenTopSimilarityIsBelowThreshold` 失败，因为当前 `miss()` 丢弃相似度。

- [ ] **步骤 3：增加未命中工厂方法**

将 `SemanticCacheLookup` 实现为：

```java
public record SemanticCacheLookup(boolean hit, Object cached, Float similarity) {

    public static SemanticCacheLookup miss() {
        return new SemanticCacheLookup(false, null, null);
    }

    public static SemanticCacheLookup miss(float similarity) {
        return new SemanticCacheLookup(false, null, similarity);
    }

    public static SemanticCacheLookup hit(Object cached, float similarity) {
        return new SemanticCacheLookup(true, cached, similarity);
    }
}
```

- [ ] **步骤 4：保留过滤后的最佳候选**

将 `DefaultSemanticCache.lookup` 的结果映射改为：

```java
.map(results -> results.stream()
        .filter(result -> rendered.version().equals(result.entry().rendererVersion()))
        .filter(result -> semantic.getEmbedding().getModel().equals(result.entry().embeddingModel()))
        .findFirst()
        .map(result -> result.similarity() >= semantic.getThreshold()
                ? SemanticCacheLookup.hit(result.entry().responseBody(), result.similarity())
                : SemanticCacheLookup.miss(result.similarity()))
        .orElseGet(SemanticCacheLookup::miss));
```

- [ ] **步骤 5：运行核心测试确认 GREEN**

运行：

```bash
mvn -Dtest=DefaultSemanticCacheTest,InMemoryVectorStoreTest test
```

预期：相关测试全部通过。

---

### 任务 2：记录相似度与可聚合耗时

**文件：**
- 修改：`src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java:61`
- 测试：`src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java:142`

**接口：**
- 消费：任务 1 的 `SemanticCacheLookup.similarity()`。
- 输出：`gateway.semantic.cache.similarity{model,result}`。
- 输出：带 Prometheus Histogram Bucket 的 `gateway.semantic.cache.lookup.duration` 和 `gateway.semantic.cache.store.duration`。

- [ ] **步骤 1：写入相似度指标失败测试**

在 `SemanticCacheStageTest` 增加：

```java
import static org.assertj.core.data.Offset.offset;

@Test
void recordsSimilarityForHitsAndBelowThresholdMisses() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    SemanticCacheStage hitStage = new SemanticCacheStage(
            TestSemanticCache.hit(Map.of("answer", "cached"), 0.99f),
            meterRegistry);
    SemanticCacheStage missStage = new SemanticCacheStage(
            TestSemanticCache.miss(0.72f),
            meterRegistry);

    StepVerifier.create(hitStage.handle(context(), providerChain(new AtomicInteger())))
            .expectNextCount(1)
            .verifyComplete();
    StepVerifier.create(missStage.handle(context(), providerChain(new AtomicInteger())))
            .expectNextCount(1)
            .verifyComplete();

    assertThat(meterRegistry.find("gateway.semantic.cache.similarity")
            .tags("model", "deepseek-chat", "result", "hit")
            .summary()
            .totalAmount()).isCloseTo(0.99, offset(0.0001));
    assertThat(meterRegistry.find("gateway.semantic.cache.similarity")
            .tags("model", "deepseek-chat", "result", "miss")
            .summary()
            .totalAmount()).isCloseTo(0.72, offset(0.0001));
}
```

扩展测试双替身：

```java
static TestSemanticCache hit(Object cached, float similarity) {
    return new TestSemanticCache(
            true,
            null,
            Mono.just(SemanticCacheLookup.hit(cached, similarity)),
            false);
}

static TestSemanticCache miss(float similarity) {
    return new TestSemanticCache(
            true,
            null,
            Mono.just(SemanticCacheLookup.miss(similarity)),
            false);
}
```

现有 `hit(Object)` 和 `miss()` 分别委托给 `1.0f` 与无候选的 `SemanticCacheLookup.miss()`，保持其他测试语义不变。

- [ ] **步骤 2：运行测试确认 RED**

运行：

```bash
mvn -Dtest=SemanticCacheStageTest#recordsSimilarityForHitsAndBelowThresholdMisses test
```

预期：失败，因为尚未注册 `gateway.semantic.cache.similarity`。

- [ ] **步骤 3：在命中和未命中路径记录相似度**

增加导入：

```java
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
```

在 `handleLookupSignal` 中获取非空 lookup 后调用：

```java
recordSimilarity(context, lookup);
```

新增方法：

```java
private void recordSimilarity(GatewayContext context, SemanticCacheLookup lookup) {
    if (lookup.similarity() == null) {
        return;
    }
    DistributionSummary.builder("gateway.semantic.cache.similarity")
            .description("Best semantic cache candidate cosine similarity")
            .tag("model", context.request().getModel())
            .tag("result", lookup.hit() ? "hit" : "miss")
            .register(meterRegistry)
            .record(lookup.similarity());
}
```

- [ ] **步骤 4：让耗时指标发布 Histogram**

将 `recordDuration` 改为：

```java
private void recordDuration(String name, GatewayContext context, String result, long startNanos) {
    Timer.builder(name)
            .publishPercentileHistogram()
            .tag("model", context.request().getModel())
            .tag("result", result)
            .register(meterRegistry)
            .record(Duration.ofNanos(System.nanoTime() - startNanos));
}
```

- [ ] **步骤 5：运行阶段与观测测试确认 GREEN**

运行：

```bash
mvn -Dtest=SemanticCacheStageTest,GatewayTelemetryTest,GatewayObservabilityContractTest test
```

预期：全部通过，现有 duration、decision 和 error 指标不回归。

---

### 任务 3：增加本地向量条目 Gauge

**文件：**
- 修改：`src/main/java/com/llmgateway/semantic/InMemoryVectorStore.java:14`
- 测试：`src/test/java/com/llmgateway/semantic/InMemoryVectorStoreTest.java:47`

**接口：**
- 消费：`GatewayProperties.Cache.Semantic.maxEntriesPerNamespace` 与 `namespaceScope`。
- 输出：`gateway.semantic.cache.entries{namespace_scope}` Gauge。
- 保留：测试使用的 `InMemoryVectorStore(Clock, int)` 构造器。

- [ ] **步骤 1：写入 Gauge 生命周期失败测试**

增加可推进的 Clock 测试替身：

```java
private static final class MutableClock extends Clock {
    private Instant instant;

    private MutableClock(Instant instant) {
        this.instant = instant;
    }

    void advanceSeconds(long seconds) {
        instant = instant.plusSeconds(seconds);
    }

    @Override
    public ZoneOffset getZone() {
        return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
        return this;
    }

    @Override
    public Instant instant() {
        return instant;
    }
}
```

增加测试：

```java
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
    store.upsert(entry("tenant-a:deepseek-chat", "c", new float[] {1, 0}, NOW.plusSeconds(10), NOW.plusSeconds(1))).block();
    assertThat(meterRegistry.get("gateway.semantic.cache.entries").gauge().value()).isEqualTo(2.0);

    clock.advanceSeconds(11);
    assertThat(meterRegistry.get("gateway.semantic.cache.entries").gauge().value()).isZero();
}
```

- [ ] **步骤 2：运行测试确认 RED**

运行：

```bash
mvn -Dtest=InMemoryVectorStoreTest#entryGaugeTracksReplacementCapacityAndExpiry test
```

预期：编译失败，因为四参数构造器和 Gauge 尚不存在。

- [ ] **步骤 3：增加 Spring 配置构造器和 Gauge**

新增导入：

```java
import com.llmgateway.config.GatewayProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
```

构造器结构：

```java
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
```

- [ ] **步骤 4：集中惰性过期清理并统计条目**

新增：

```java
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
```

让 `search` 与 `upsert` 调用 `removeExpired`，避免三处过期判断不一致。

- [ ] **步骤 5：运行向量存储测试确认 GREEN**

运行：

```bash
mvn -Dtest=InMemoryVectorStoreTest,DefaultSemanticCacheTest test
```

预期：容量、TTL、排序、命名空间和 Gauge 测试全部通过。

---

### 任务 4：增加独立演示 Profile

**文件：**
- 新建：`src/main/resources/application-semantic-cache-demo.yml`
- 新建：`src/test/java/com/llmgateway/config/SemanticCacheDemoProfileTest.java`
- 保留测试：`src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java`

**接口：**
- 主租户密钥：`gw_test_key`，Key ID `dev-key`，Tenant `local-dev`。
- 隔离租户密钥：`gw_other_test_key`，Key ID `other-demo-key`，Tenant `other-demo`。
- Provider：`mock-semantic`，固定延迟 `50ms`，输入/输出定价 `0.001/0.002 USD per 1K tokens`。

- [ ] **步骤 1：先写 Profile 绑定失败测试**

创建：

```java
package com.llmgateway.config;

import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.env.MutablePropertySources;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticCacheDemoProfileTest {

    @Test
    void semanticDemoUsesLocalAdaptersAndPricedMockProvider() throws IOException {
        ClassPathResource resource = new ClassPathResource("application-semantic-cache-demo.yml");
        assertThat(resource.exists()).isTrue();

        MutablePropertySources sources = new MutablePropertySources();
        new YamlPropertySourceLoader()
                .load("semantic-cache-demo", resource)
                .forEach(sources::addLast);

        GatewayProperties properties = new Binder(ConfigurationPropertySources.from(sources))
                .bind("gateway", Bindable.of(GatewayProperties.class))
                .orElseThrow(() -> new AssertionError("gateway properties were not bound"));

        assertThat(properties.getAuth().getApiKeys())
                .extracting(GatewayProperties.ApiKey::getTenant)
                .containsExactly("local-dev", "other-demo");
        assertThat(properties.getCache().getExact().isEnabled()).isTrue();
        assertThat(properties.getCache().getSemantic().isEnabled()).isTrue();
        assertThat(properties.getCache().getSemantic().getThreshold()).isEqualTo(0.99);
        assertThat(properties.getCache().getSemantic().getEmbedding().getType()).isEqualTo("local-lexical");
        assertThat(properties.getCache().getSemantic().getVectorStore().getType()).isEqualTo("in-memory");
        assertThat(properties.getProviders()).hasSize(1);
        assertThat(properties.getProviders().getFirst().getType()).isEqualTo("mock");
        assertThat(properties.getProviders().getFirst().getMockDelay()).isEqualTo(Duration.ofMillis(50));
        assertThat(properties.getProviders().getFirst().getPricing()).containsKey("deepseek-chat");
    }
}
```

- [ ] **步骤 2：运行测试确认 RED**

运行：

```bash
mvn -Dtest=SemanticCacheDemoProfileTest test
```

预期：失败，因为 `application-semantic-cache-demo.yml` 不存在。

- [ ] **步骤 3：创建演示配置**

配置内容：

```yaml
gateway:
  auth:
    api-keys:
      - id: dev-key
        tenant: local-dev
        key-hash: dd64f65d484c1e9f334aa12360b5cc4e19690e003743d31d2b4ee2bbc24010cc
        enabled: true
        rate-qps: 500
        burst: 1000
      - id: other-demo-key
        tenant: other-demo
        key-hash: a1a5d0a069cd1b7701cd7f8fa34fba59d247068d26e8b23f97241b0775b80388
        enabled: true
        rate-qps: 500
        burst: 1000
  cache:
    exact:
      enabled: true
      ttl: 30m
      only-when-temperature-below: 0.3
      only-when-top-p-below: 0.3
      allow-missing-temperature: false
    semantic:
      enabled: true
      ttl: 30m
      threshold: 0.99
      top-k: 3
      max-entries-per-namespace: 1000
      namespace-scope: tenant
      only-when-temperature-below: 0.3
      only-when-top-p-below: 0.3
      allow-missing-temperature: false
      embedding:
        type: local-lexical
        model: local-lexical-v1
        timeout: 300ms
      vector-store:
        type: in-memory
  providers:
    - name: mock-semantic
      type: mock
      enabled: true
      base-url: http://mock.local
      mock-delay: 50ms
      mock-response: semantic-cache-demo
      models:
        - deepseek-chat
      pricing:
        deepseek-chat:
          input-per-1k: 0.001
          output-per-1k: 0.002
```

- [ ] **步骤 4：运行配置测试确认 GREEN**

运行：

```bash
mvn -Dtest=SemanticCacheDemoProfileTest,GatewayPropertiesSemanticCacheTest test
```

预期：演示 Profile 绑定通过，默认语义缓存仍为关闭状态。

---

### 任务 5：增加语义缓存契约压测脚本

**文件：**
- 新建：`scripts/benchmark-semantic-cache.sh`
- 参考但不修改：`scripts/benchmark-cache-cost.sh:1`

**接口：**
- 参数：`--url`、`--api-key`、`--other-api-key`、`--model`、`--requests`、`--concurrency`、`--report-dir`、`--run-token`。
- 输出：`*-semantic-cache.tsv`、`*-curl-errors.log`、`*-metrics-before.txt`、`*-metrics-after.txt`、`*-semantic-cache.md`。
- 退出码：参数错误 `2`，网关不可达 `3`，响应头契约失败 `4`，指标契约失败 `5`。

- [ ] **步骤 1：验证脚本当前不存在**

运行：

```bash
bash scripts/benchmark-semantic-cache.sh --help
```

预期：退出非零并提示文件不存在。

- [ ] **步骤 2：实现参数、依赖与清理逻辑**

脚本开头必须包含：

```bash
#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
API_KEY="${API_KEY:-gw_test_key}"
OTHER_API_KEY="${OTHER_API_KEY:-gw_other_test_key}"
MODEL="${MODEL:-deepseek-chat}"
REQUESTS="${REQUESTS:-100}"
CONCURRENCY="${CONCURRENCY:-10}"
REPORT_DIR="${REPORT_DIR:-benchmark-results}"
CONNECT_TIMEOUT="${CONNECT_TIMEOUT:-2}"
MAX_TIME="${MAX_TIME:-15}"
RUN_TOKEN="${RUN_TOKEN:-run$(date -u +%Y%m%dT%H%M%SZ)${BASHPID}}"

TEMP_DIR=""
cleanup() {
  if [[ -n "$TEMP_DIR" && -d "$TEMP_DIR" ]]; then
    rm -rf "$TEMP_DIR"
  fi
}
trap cleanup EXIT
```

`usage` 必须列出全部参数、演示启动命令和输出文件。使用 `require_command` 检查 `awk`、`curl`、`date`、`mktemp`、`sed`、`sort`、`wc`，使用 `require_positive_int` 校验请求数和并发数。

- [ ] **步骤 3：实现确定性提示词和单请求采集**

提示词必须重复唯一 Token，避免同一进程中的旧条目产生跨次命中：

```bash
PROMPT_BASE="semantic cache evidence ${RUN_TOKEN} ${RUN_TOKEN} ${RUN_TOKEN} ${RUN_TOKEN}"
SEED_PROMPT="${PROMPT_BASE}."
HIT_PROMPT="${PROMPT_BASE}!"
OTHER_TENANT_PROMPT="${PROMPT_BASE}?"
UNRELATED_PROMPT="unrelated weather control ${RUN_TOKEN} ${RUN_TOKEN} ${RUN_TOKEN} ${RUN_TOKEN}"
```

实现 `request_once phase api_key prompt temperature cache_mode`，输出以下 TSV 字段：

```text
phase status cache semantic served_by provider latency_ms
```

响应头解析必须大小写不敏感；Provider 头不存在时输出 `NONE`。`cache_mode=off` 时添加 `x-gateway-cache: off`。

- [ ] **步骤 4：实现契约断言与执行顺序**

顺序固定为：

```text
metrics-before
seed-contract
semantic-hit performance phase
cache-bypass performance phase
unrelated negative control
high-temperature negative control
other-tenant negative control
metrics-after
report
```

断言：

```bash
assert_row "seed" "2xx" "SEMANTIC_MISS" "MISS" "provider" "mock-semantic"
assert_row "semantic-hit" "2xx" "SEMANTIC_HIT" "HIT" "cache" "NONE"
assert_row "cache-bypass" "2xx" "BYPASS" "NONE" "provider" "mock-semantic"
assert_row "unrelated-control" "2xx" "SEMANTIC_MISS" "MISS" "provider" "mock-semantic"
assert_row "temperature-control" "2xx" "SEMANTIC_BYPASS" "BYPASS" "provider" "mock-semantic"
assert_row "tenant-control" "2xx" "SEMANTIC_MISS" "MISS" "provider" "mock-semantic"
```

并发阶段复用现有脚本的 `run_phase`、`avg_latency` 和 `percentile_latency` 算法，但字段索引按新 TSV 调整为第七列延迟。

- [ ] **步骤 5：实现指标差分**

实现：

```bash
metric_sum() {
  local file="$1"
  local metric="$2"
  local required_label="${3:-}"
  awk -v metric="$metric" -v required_label="$required_label" '
    $1 ~ ("^" metric "(\\{|$)") && (required_label == "" || index($1, required_label) > 0) {
      sum += $2
    }
    END { printf "%.12f", sum + 0 }
  ' "$file"
}

metric_delta() {
  local metric="$1"
  local required_label="${2:-}"
  local before
  local after
  before="$(metric_sum "$METRICS_BEFORE" "$metric" "$required_label")"
  after="$(metric_sum "$METRICS_AFTER" "$metric" "$required_label")"
  awk -v before="$before" -v after="$after" 'BEGIN { printf "%.12f", after - before }'
}
```

至少计算：

```text
gateway_semantic_cache_decisions_total decision="hit"
gateway_semantic_cache_decisions_total decision="miss"
gateway_semantic_cache_decisions_total decision="bypass"
gateway_semantic_cache_similarity_count result="hit"
gateway_cost_saved_usd_total cache="SEMANTIC_HIT"
gateway_cost_usd_total cache="BYPASS"
gateway_semantic_cache_entries
```

语义命中次数小于 `REQUESTS`、节省成本不大于零、绕过实际成本不大于零或条目数小于一时，以退出码 `5` 失败。

- [ ] **步骤 6：生成 Markdown 报告**

报告必须包含：

```markdown
# LLM Gateway Semantic Cache Benchmark

## Environment
## Contract Evidence
## Performance Summary
## Cost And Metrics Delta
## Generated Files
## Interpretation
## Limitations
```

性能表必须同时列出语义命中和缓存绕过阶段的请求数、2xx、错误、QPS、平均延迟、P50、P95、P99 与主要缓存状态。限制部分明确说明使用本地 lexical embedding、内存向量库和固定延迟 Mock Provider。

- [ ] **步骤 7：执行静态验证**

运行：

```bash
chmod +x scripts/benchmark-semantic-cache.sh
bash -n scripts/benchmark-semantic-cache.sh
scripts/benchmark-semantic-cache.sh --help
```

预期：语法检查通过，帮助信息退出码为零并列出全部参数。

---

### 任务 6：增加 Grafana 面板与文档

**文件：**
- 修改：`observability/grafana/dashboards/llm-gateway-overview.json:1`
- 修改：`README.md:44`
- 修改：`docs/design/semantic-cache-design.md:1`

**接口：**
- Grafana 面板 ID 使用 `10` 至 `15`。
- 面板从 `y=22` 开始，每个宽度 `8`，每行三个。
- Dashboard `version` 从 `1` 增加到 `2`。

- [ ] **步骤 1：记录当前 Dashboard 缺少语义面板**

运行：

```bash
rg 'Semantic Cache Decisions|Semantic Lookup P95|Semantic Similarity|Semantic Entries|Semantic Fail-Open Errors|Semantic Saved Cost' observability/grafana/dashboards/llm-gateway-overview.json
```

预期：没有匹配并退出非零。

- [ ] **步骤 2：增加六个低基数面板**

面板与 PromQL：

```promql
# ID 10: Semantic Cache Decisions
sum by (decision) (rate(gateway_semantic_cache_decisions_total{model=~"$model"}[5m]))

# ID 11: Semantic Lookup P95
histogram_quantile(0.95, sum by (le, result) (rate(gateway_semantic_cache_lookup_duration_seconds_bucket{model=~"$model"}[5m])))

# ID 12: Semantic Similarity
sum by (result) (rate(gateway_semantic_cache_similarity_sum{model=~"$model"}[5m]))
/
sum by (result) (rate(gateway_semantic_cache_similarity_count{model=~"$model"}[5m]))

# ID 13: Semantic Entries
sum(gateway_semantic_cache_entries)

# ID 14: Semantic Fail-Open Errors
sum by (operation) (rate(gateway_semantic_cache_errors_total{model=~"$model"}[5m]))

# ID 15: Semantic Saved Cost
sum(increase(gateway_cost_saved_usd_total{model=~"$model",cache="SEMANTIC_HIT"}[5m]))
```

ID 13 使用 `stat`，其余使用 `timeseries`。相似度单位使用 `percentunit`，延迟使用 `s`，成本使用 `currencyUSD`。

- [ ] **步骤 3：更新 README 演示流程**

新增 `Semantic Cache Demo` 和 `Semantic Cache Benchmark` 两节，至少包含：

```bash
docker compose up -d redis prometheus grafana
mvn spring-boot:run -Dspring-boot.run.profiles=semantic-cache-demo

scripts/benchmark-semantic-cache.sh --requests 200 --concurrency 20
```

手工演示使用运行 Token 和仅标点不同的提示词，并说明预期 `SEMANTIC_MISS`、`SEMANTIC_HIT` 与 `BYPASS` 响应头。注明 `gw_other_test_key` 只用于租户隔离负向控制。

- [ ] **步骤 4：更新设计状态**

将文档顶部状态更新为：

```text
Status: M3-S1 through M3-S4 implemented; M3-S5 pending
```

在实现里程碑中标记 S1-S4 已完成，S5 保持后续项。

- [ ] **步骤 5：验证 JSON 与文档引用**

运行：

```bash
python3 -m json.tool observability/grafana/dashboards/llm-gateway-overview.json >/dev/null
rg -n 'semantic-cache-demo|benchmark-semantic-cache|latest-semantic-cache-report' README.md docs/design/semantic-cache-design.md
```

预期：JSON 合法，所有新增文档链接均存在。

---

### 任务 7：端到端验证并固化报告

**文件：**
- 新建：`docs/performance/latest-semantic-cache-report.md`
- 读取：`benchmark-results/*-semantic-cache.md`
- 验证：全部本次修改文件。

**接口：**
- 演示只依赖本地 Redis 和应用进程。
- Prometheus/Grafana 容器用于仪表盘验证，不影响压测脚本读取 Actuator 指标。

- [ ] **步骤 1：运行聚焦测试**

运行：

```bash
mvn -Dtest=DefaultSemanticCacheTest,InMemoryVectorStoreTest,SemanticCacheStageTest,SemanticCacheDemoProfileTest test
```

预期：全部通过。

- [ ] **步骤 2：运行全量测试**

运行：

```bash
mvn test
```

预期：零失败、零错误。

- [ ] **步骤 3：启动本地依赖与演示应用**

运行：

```bash
docker compose up -d redis prometheus grafana
mvn spring-boot:run -Dspring-boot.run.profiles=semantic-cache-demo
```

预期：`/actuator/health` 返回 `UP`，无需设置外部模型 API Key。

- [ ] **步骤 4：执行正式演示压测**

运行：

```bash
scripts/benchmark-semantic-cache.sh --requests 200 --concurrency 20
```

预期：退出码为零；语义阶段全部为 `SEMANTIC_HIT`；绕过阶段全部为 `BYPASS`；成本和指标差分为正。

- [ ] **步骤 5：固化最新报告**

根据生成报告创建 `docs/performance/latest-semantic-cache-report.md`，保留：

- 日期、Commit/工作区状态、Java 与运行环境；
- Profile、Mock 延迟、请求数和并发数；
- 契约结果；
- QPS、平均延迟、P50/P95/P99；
- 实际成本与节省成本；
- 指标快照摘要；
- 本地 Mock 与 lexical embedding 限制说明。

- [ ] **步骤 6：执行最终静态检查**

运行：

```bash
git diff --check
bash -n scripts/benchmark-semantic-cache.sh
python3 -m json.tool observability/grafana/dashboards/llm-gateway-overview.json >/dev/null
```

预期：全部退出零。

- [ ] **步骤 7：执行最终回归测试**

运行：

```bash
mvn test
```

预期：全量测试通过，并记录最终测试总数、失败数、错误数和跳过数。
