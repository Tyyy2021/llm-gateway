# 语义缓存 S5C 真实评测与生产证据 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 用真实百炼 Embedding、Redis Stack 和真实生成模型完成阈值校准、端到端合约、性能/成本证据、Dashboard 与中文面试材料，使 S5 成为可复现的简历级项目交付。

**Architecture:** 生产 Profile 继续使用现有多 Provider Router：DeepSeek 负责默认生成，百炼 Qwen3.7 Max 固定快照负责高质量生成，百炼 `text-embedding-v4` 负责语义表示，Redis Stack 负责检索。独立 Python 标准库评测器在版本化 150 例数据集上比较 1024/2048 维并自动选择“困难负样本零误命中”下召回率最高的阈值；Shell + Python 报告链路再验证真实请求、故障降级、p95 和显式汇率下的估算净节省。

**Tech Stack:** Java 21、Spring Boot 3.3.13、WebFlux、Redis Stack `7.4.0-v8`、DeepSeek OpenAI-Compatible API、阿里云百炼 OpenAI-Compatible API、可选 SiliconFlow API、Python 3 标准库、Bash、curl、Prometheus、Grafana、JUnit 5、Maven。

## Global Constraints

- 必须先完成 S5A 与 S5B 的 Completion Gate，且 `mvn clean test` 通过。
- 默认生成模型为 `deepseek-v4-flash`；高质量生成模型固定为 `qwen3.7-max-2026-06-08`；默认 Embedding 为百炼 `text-embedding-v4`。
- DeepSeek 与 Qwen 生成结果必须按客户端请求模型隔离，不能跨模型命中。
- 百炼必测 1024/2048 维；只有配置 `SILICONFLOW_API_KEY` 时才增加 `Qwen/Qwen3-Embedding-8B` 对照，不因缺少该 Key 失败。
- 阈值选择的第一约束是困难负样本误命中率为 0；在满足约束的阈值中最大化正样本召回率，目标不低于 85%。
- Reranker 不进入 S5；若所有单阶段候选都无法达到门槛，S5C 必须输出“不启用生产 Profile”，再单独设计 S5.2。
- 真实 API 评测和端到端测试不得加入默认 Maven/CI；Mock、Parser、Dataset 和 Report Tests 必须默认运行。
- `.env` 只能由严格 Key/Value Parser 加载，权限必须为 600；脚本不得 `source`/`eval` 文件，不得打印变量值。
- Key 只允许来自 `DASHSCOPE_API_KEY`、`DEEPSEEK_API_KEY`、可选 `SILICONFLOW_API_KEY`。
- 日志、报告和 Raw Result 不得保存 API Key、Authorization Header、Prompt 向量、供应商完整响应 Header 或缓存响应正文。
- 版本化评测集只能使用人工构造数据，不得包含真实用户数据。
- Runtime 成本保留原生币种；CNY 与 USD 只在离线报告中按显式 `FX_CNY_TO_USD`、`FX_DATE`、`FX_SOURCE` 换算，代码不得联网获取汇率。
- 真实报告必须记录运行时间、模型 ID、维度、阈值、镜像版本、请求数、汇率与数据集 SHA-256。
- Compose 中 Redis 镜像固定为 `redis/redis-stack-server:7.4.0-v8`。
- 默认 `application.yml` 和无 Key 本地 Demo 行为保持不变。
- 所有说明、评测结论、性能报告和面试材料使用中文；代码标识符与既有 README 命令保持英文。
- 设计依据：`docs/superpowers/specs/2026-07-11-semantic-cache-s5-production-adapters-design.md`。

## File Structure

### 生产配置与 Provider 兼容

- `src/main/resources/application-semantic-cache-production.yml`：真实 Embedding、Redis Stack、DeepSeek/Qwen 生成路由。
- `src/main/resources/semantic-cache-production-policy.properties`：评测器可原子更新的启用门禁、维度、Space ID 与阈值。
- `.env.example`：只列变量名和空值，不含凭据。
- `scripts/run-semantic-cache-production.sh`：不执行 Env 内容的安全启动入口。
- `src/main/java/com/llmgateway/config/GatewayProperties.java`：Provider 增加显式 Chat Completions Path。
- `src/main/java/com/llmgateway/provider/OpenAiCompatibleProvider.java`：DeepSeek 与百炼不同路径均使用配置值。
- `docker-compose.yml`：普通 Redis 换成固定 Redis Stack Server。

### 评测数据与工具

- `benchmarks/semantic-cache/evaluation-cases.jsonl`：由确定性生成器产生并提交的 150 例中英文数据集。
- `scripts/build_semantic_cache_eval_dataset.py`：25 个双语概念生成 50 正例、50 困难负例、50 无关负例。
- `scripts/__init__.py`：允许标准库 Unittest 稳定导入评测模块。
- `scripts/tests/__init__.py`：测试包标记。
- `scripts/evaluate-semantic-embeddings.py`：真实 API、批量 Embedding、阈值扫描、成本、报告与 Policy Promotion。
- `scripts/semantic_eval.py`：可单测的纯函数和 HTTP Client 模块。
- `scripts/tests/test_semantic_eval.py`：Dataset、HTTP、阈值、脱敏和 Policy 单元测试。

### 端到端证据工具

- `scripts/benchmark-semantic-cache-production.sh`：正常、Embedding 故障、Redis 故障与写回故障模式。
- `scripts/reset-semantic-cache-benchmark-data.sh`：只清理当前 Space 的 Entry/Capacity 与精确缓存，不删除索引或 Schema Metadata。
- `scripts/semantic_cache_report.py`：可单测的 TSV、Prometheus Delta、汇率和报告函数。
- `scripts/render-semantic-cache-production-report.py`：调用核心模块生成中文报告的 CLI。
- `scripts/tests/test_semantic_cache_report.py`：Histogram、Counter、汇率与净节省单元测试。
- `docs/performance/latest-semantic-embedding-evaluation.md`：真实模型对照结论。
- `docs/performance/latest-semantic-cache-production-report.md`：真实端到端性能与成本证据。
- `docs/interview/semantic-cache-s5-interview-guide.md`：面试讲解、取舍、指标和追问答案。

### 修改测试与文档

- `src/test/java/com/llmgateway/provider/OpenAiCompatibleProviderTest.java`
- `src/test/java/com/llmgateway/config/SemanticCacheProductionProfileTest.java`
- `src/test/java/com/llmgateway/observability/GatewayObservabilityContractTest.java`
- `observability/grafana/dashboards/llm-gateway-overview.json`
- `docs/design/semantic-cache-design.md`
- `README.md`

---

### Task 1: 打通双生成 Provider 与生产 Profile

**Files:**
- Modify: `src/main/java/com/llmgateway/config/GatewayProperties.java`
- Modify: `src/main/java/com/llmgateway/provider/OpenAiCompatibleProvider.java`
- Create: `src/test/java/com/llmgateway/provider/OpenAiCompatibleProviderTest.java`
- Create: `src/main/resources/application-semantic-cache-production.yml`
- Create: `src/main/resources/semantic-cache-production-policy.properties`
- Create: `.env.example`
- Create: `scripts/run-semantic-cache-production.sh`
- Modify: `docker-compose.yml`
- Create: `src/test/java/com/llmgateway/config/SemanticCacheProductionProfileTest.java`

**Interfaces:**
- Consumes: S5A/S5B Adapter、现有 Provider Registry、`DASHSCOPE_API_KEY` 与 `DEEPSEEK_API_KEY`。
- Produces: `Provider.chatCompletionsPath`、固定 Redis Stack Compose 与不含 Secret 的真实生产 Profile。

- [ ] **Step 1: Write failing provider-path contract tests**

测试使用 Reactor Netty 捕获 URI 和正文：

```java
private DisposableServer server;
private final AtomicReference<String> requestUri = new AtomicReference<>();

@AfterEach
void stopServer() {
    if (server != null) {
        server.disposeNow();
    }
}

@Test
void usesProviderSpecificChatCompletionsPath() {
    server = HttpServer.create()
            .port(0)
            .handle((request, response) -> {
                requestUri.set(request.uri());
                return request.receive().then(response.status(200)
                        .header("Content-Type", "application/json")
                        .sendString(Mono.just("{\"id\":\"ok\"}"))
                        .then());
            })
            .bindNow();
    GatewayProperties.Provider provider = provider(
            "http://127.0.0.1:" + server.port(),
            "/compatible-mode/v1/chat/completions");
    OpenAiCompatibleProvider client = new OpenAiCompatibleProvider(WebClient.builder());

    StepVerifier.create(client.chat(request("qwen3.7-max-2026-06-08"), provider))
            .expectNext(Map.of("id", "ok"))
            .verifyComplete();

    assertThat(requestUri).hasValue("/compatible-mode/v1/chat/completions");
}

@Test
void defaultPathRemainsBackwardCompatible() {
    GatewayProperties.Provider provider = new GatewayProperties.Provider();

    assertThat(provider.getChatCompletionsPath())
            .isEqualTo("/v1/chat/completions");
}

@Test
void streamingUsesTheSameProviderSpecificPath() {
    server = HttpServer.create()
            .port(0)
            .handle((request, response) -> {
                requestUri.set(request.uri());
                return request.receive().then(response.status(200)
                        .header("Content-Type", "text/event-stream")
                        .sendString(Mono.just("data: {\"id\":\"chunk\"}\n\n"))
                        .then());
            })
            .bindNow();
    GatewayProperties.Provider provider = provider(
            "http://127.0.0.1:" + server.port(),
            "/compatible-mode/v1/chat/completions");
    OpenAiCompatibleProvider client = new OpenAiCompatibleProvider(WebClient.builder());

    StepVerifier.create(client.chatStream(
                    request("qwen3.7-max-2026-06-08"), provider))
            .assertNext(event -> assertThat(event.data()).isEqualTo("{\"id\":\"chunk\"}"))
            .thenCancel()
            .verify();

    assertThat(requestUri).hasValue("/compatible-mode/v1/chat/completions");
}

@Test
void providerErrorsDoNotExposeUpstreamBodyOrApiKey() {
    server = HttpServer.create()
            .port(0)
            .handle((request, response) -> response.status(400)
                    .header("Content-Type", "application/json")
                    .sendString(Mono.just(
                            "{\"error\":\"secret-test-key test prompt\"}"))
                    .then())
            .bindNow();
    GatewayProperties.Provider provider = provider(
            "http://127.0.0.1:" + server.port(),
            "/compatible-mode/v1/chat/completions");
    OpenAiCompatibleProvider client = new OpenAiCompatibleProvider(WebClient.builder());

    StepVerifier.create(client.chat(request("qwen3.7-max-2026-06-08"), provider))
            .expectErrorSatisfies(error -> {
                assertThat(error).isInstanceOf(ProviderException.class);
                assertThat(error.getMessage())
                        .isEqualTo("Provider test returned HTTP 400")
                        .doesNotContain("secret-test-key", "test prompt");
            })
            .verify();
}

private GatewayProperties.Provider provider(String baseUrl, String path) {
    GatewayProperties.Provider provider = new GatewayProperties.Provider();
    provider.setName("test");
    provider.setBaseUrl(baseUrl);
    provider.setApiKey("test-key");
    provider.setChatCompletionsPath(path);
    return provider;
}

private ChatRequest request(String model) {
    ChatMessage message = new ChatMessage();
    message.setRole("user");
    message.setContent("test prompt");
    ChatRequest request = new ChatRequest();
    request.setModel(model);
    request.setMessages(List.of(message));
    return request;
}
```

- [ ] **Step 2: Run provider test and verify failure**

```bash
mvn -Dtest=OpenAiCompatibleProviderTest test
```

Expected: FAIL，因为 `chatCompletionsPath` 尚不存在且 Provider 写死 `/v1/chat/completions`。

- [ ] **Step 3: Add explicit path property and use it for sync/stream calls**

`GatewayProperties.Provider` 增加：

```java
@NotBlank
private String chatCompletionsPath = "/v1/chat/completions";

public String getChatCompletionsPath() {
    return chatCompletionsPath;
}

public void setChatCompletionsPath(String chatCompletionsPath) {
    this.chatCompletionsPath = chatCompletionsPath;
}
```

`OpenAiCompatibleProvider.chat` 和 `chatStream` 都替换为：

```java
webClient(provider).post()
        .uri(provider.getChatCompletionsPath())
```

路径必须以 `/` 开头；新增构造期辅助校验：

```java
private String chatPath(GatewayProperties.Provider provider) {
    String path = provider.getChatCompletionsPath();
    if (!StringUtils.hasText(path) || !path.startsWith("/")) {
        throw new ProviderException(
                502,
                "Provider %s chat completions path is invalid".formatted(provider.getName()));
    }
    return path;
}
```

实际调用写为 `.uri(chatPath(provider))`，异常不包含 Key。

同步与流式调用的 `onStatus` 都不得读取或回传上游错误正文，统一释放响应后返回固定消息：

```java
.onStatus(HttpStatusCode::isError, response -> {
    int status = response.statusCode().value();
    return response.releaseBody().then(Mono.error(new ProviderException(
            status,
            "Provider %s returned HTTP %d".formatted(provider.getName(), status))));
})
```

这样保留状态码供重试/熔断分类，同时不让可能回显 Prompt 的上游正文进入客户端错误、日志或报告。

- [ ] **Step 4: Write failing production-profile binding test**

```java
@Test
void productionProfileUsesRealAdaptersAndSeparatedGenerationModels() throws IOException {
    MutablePropertySources sources = new MutablePropertySources();
    new YamlPropertySourceLoader()
            .load("semantic-production", new ClassPathResource(
                    "application-semantic-cache-production.yml"))
            .forEach(sources::addLast);
    sources.addLast(new ResourcePropertySource(
            "semantic-policy",
            new ClassPathResource("semantic-cache-production-policy.properties")));
    sources.addFirst(new MapPropertySource("test-env", Map.of(
            "DASHSCOPE_API_KEY", "test-dashscope-key",
            "DEEPSEEK_API_KEY", "test-deepseek-key",
            "DEEPSEEK_V4_FLASH_INPUT_PER_1K_USD", "0.001",
            "DEEPSEEK_V4_FLASH_OUTPUT_PER_1K_USD", "0.002")));

    GatewayProperties properties = new Binder(
            ConfigurationPropertySources.from(sources),
            new PropertySourcesPlaceholdersResolver(sources))
            .bind("gateway", Bindable.of(GatewayProperties.class))
            .orElseThrow();

    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    String approved = new Binder(ConfigurationPropertySources.from(sources))
            .bind("gateway.cache.semantic.enabled", Bindable.of(String.class))
            .orElseThrow();
    assertThat(approved).isIn("true", "false");
    assertThat(semantic.isEnabled()).isEqualTo(Boolean.parseBoolean(approved));
    assertThat(semantic.getEmbedding().getType()).isEqualTo("openai-compatible");
    assertThat(semantic.getEmbedding().getProvider()).isEqualTo("bailian");
    assertThat(semantic.getEmbedding().getModel()).isEqualTo("text-embedding-v4");
    assertThat(semantic.getVectorStore().getType()).isEqualTo("redis-stack");
    assertThat(properties.getRateLimit().isFailOpen()).isTrue();
    assertThat(properties.getAuth().getApiKeys())
            .extracting(GatewayProperties.ApiKey::getTenant)
            .containsExactly("local-dev", "other-demo");
    assertThat(properties.getProviders()).extracting(GatewayProperties.Provider::getName)
            .containsExactly("deepseek", "qwen-bailian");
    assertThat(properties.getProviders().get(0).getModels())
            .containsExactly("deepseek-v4-flash");
    assertThat(properties.getProviders().get(1).getModels())
            .containsExactly("qwen3.7-max-2026-06-08");
}
```

测试同时读取 `semantic-cache-production-policy.properties` 并断言 1024 维、`qwen-text-embedding-v4-1024-v1`、阈值 0.95，且 `gateway.cache.semantic.enabled` 明确存在。Task 1 初始文件值为 `false`；Task 4 只有真实评测通过后才原子改为 `true`，因此测试不能把审批结果硬编码为固定布尔值。

- [ ] **Step 5: Create the exact production profile and policy**

`semantic-cache-production-policy.properties` 初始内容：

```properties
gateway.cache.semantic.enabled=false
gateway.cache.semantic.threshold=0.95
gateway.cache.semantic.embedding.dimensions=1024
gateway.cache.semantic.embedding.space-id=qwen-text-embedding-v4-1024-v1
```

`application-semantic-cache-production.yml`：

```yaml
spring:
  config:
    import: classpath:semantic-cache-production-policy.properties

gateway:
  auth:
    api-keys:
      - id: dev-key
        tenant: local-dev
        key-hash: dd64f65d484c1e9f334aa12360b5cc4e19690e003743d31d2b4ee2bbc24010cc
        enabled: true
        rate-qps: 50
        burst: 100
      - id: other-demo-key
        tenant: other-demo
        key-hash: a1a5d0a069cd1b7701cd7f8fa34fba59d247068d26e8b23f97241b0775b80388
        enabled: true
        rate-qps: 50
        burst: 100
  rate-limit:
    enabled: true
    fail-open: true
  cache:
    exact:
      enabled: true
    semantic:
      ttl: 30m
      top-k: 5
      max-entries-per-namespace: 10000
      only-when-temperature-below: 0.3
      only-when-top-p-below: 0.3
      allow-missing-temperature: false
      embedding:
        type: openai-compatible
        provider: bailian
        base-url: ${SEMANTIC_EMBEDDING_BASE_URL:https://dashscope.aliyuncs.com/compatible-mode/v1}
        api-key: ${DASHSCOPE_API_KEY:}
        model: text-embedding-v4
        timeout: 1s
        input-per-1k: 0.0005
        currency: CNY
      vector-store:
        type: redis-stack
        key-prefix: llmgw:semantic
        initialize-schema: true
        timeout: 200ms
  routing:
    strategy: model-alias
  providers:
    - name: deepseek
      type: openai-compatible
      enabled: true
      base-url: ${DEEPSEEK_BASE_URL:https://api.deepseek.com}
      chat-completions-path: ${DEEPSEEK_CHAT_COMPLETIONS_PATH:/v1/chat/completions}
      api-key: ${DEEPSEEK_API_KEY:}
      models:
        - deepseek-v4-flash
      pricing:
        deepseek-v4-flash:
          input-per-1k: ${DEEPSEEK_V4_FLASH_INPUT_PER_1K_USD}
          output-per-1k: ${DEEPSEEK_V4_FLASH_OUTPUT_PER_1K_USD}
    - name: qwen-bailian
      type: openai-compatible
      enabled: true
      base-url: https://dashscope.aliyuncs.com
      chat-completions-path: /compatible-mode/v1/chat/completions
      api-key: ${DASHSCOPE_API_KEY:}
      models:
        - qwen3.7-max-2026-06-08
```

Policy Import 只提供四项受评测门禁控制的值，Profile 不重复定义它们。初始 `enabled=false` 保证尚未获得真实 Recall/FPR 证据时，即使误启动 Production Profile 也不会启用语义命中；评测通过后的 Task 4 才提交 `enabled=true`。

- [ ] **Step 6: Replace Compose Redis and add safe env template**

`docker-compose.yml`：

```yaml
services:
  redis:
    image: redis/redis-stack-server:7.4.0-v8
    container_name: llm-gateway-redis
    ports:
      - "6379:6379"
    environment:
      REDIS_ARGS: "--appendonly no"
```

`.env.example`：

```dotenv
DASHSCOPE_API_KEY=
DEEPSEEK_API_KEY=
# 2026-07-11 官方 Cache-Miss Input / Output 单价折算为每 1K Token；真实报告前重新核对。
DEEPSEEK_V4_FLASH_INPUT_PER_1K_USD=0.00014
DEEPSEEK_V4_FLASH_OUTPUT_PER_1K_USD=0.00028
SILICONFLOW_API_KEY=
SILICONFLOW_INPUT_PER_1K_CNY=
FX_CNY_TO_USD=
FX_DATE=
FX_SOURCE=manual-input
```

`scripts/run-semantic-cache-production.sh`：

```bash
#!/usr/bin/env bash
set -euo pipefail

ENV_FILE="${ENV_FILE:-.env}"
[[ -f "$ENV_FILE" ]] || { echo "env file not found: $ENV_FILE" >&2; exit 2; }
[[ "$(stat -c '%a' "$ENV_FILE")" == "600" ]] || {
  echo "env file mode must be 600" >&2
  exit 2
}

while IFS='=' read -r key value; do
  [[ -z "$key" || "$key" == \#* ]] && continue
  case "$key" in
    DASHSCOPE_API_KEY|DEEPSEEK_API_KEY|DEEPSEEK_V4_FLASH_INPUT_PER_1K_USD|DEEPSEEK_V4_FLASH_OUTPUT_PER_1K_USD)
      export "$key=$value"
      ;;
  esac
done < "$ENV_FILE"

for required in DASHSCOPE_API_KEY DEEPSEEK_API_KEY \
  DEEPSEEK_V4_FLASH_INPUT_PER_1K_USD DEEPSEEK_V4_FLASH_OUTPUT_PER_1K_USD; do
  [[ -n "${!required:-}" ]] || {
    echo "required environment variable is missing: $required" >&2
    exit 2
  }
done

POLICY_FILE="src/main/resources/semantic-cache-production-policy.properties"
policy_enabled="false"
while IFS='=' read -r key value; do
  [[ "$key" == "gateway.cache.semantic.enabled" ]] && policy_enabled="$value"
done < "$POLICY_FILE"
[[ "$policy_enabled" == "true" ]] || {
  echo "production semantic policy has not passed real evaluation" >&2
  exit 3
}

exec mvn spring-boot:run \
  -Dspring-boot.run.profiles=semantic-cache-production \
  "$@"
```

- [ ] **Step 7: Run profile, provider, and Compose checks**

```bash
mvn -Dtest=OpenAiCompatibleProviderTest,SemanticCacheProductionProfileTest test
bash -n scripts/run-semantic-cache-production.sh
docker compose config >/tmp/llm-gateway-compose.yml
rg -n 'redis/redis-stack-server:7.4.0-v8' /tmp/llm-gateway-compose.yml
```

Expected: Tests PASS；Compose Config 成功且只显示固定 Redis Stack Tag。

- [ ] **Step 8: Commit production profile**

```bash
git add src/main/java/com/llmgateway/config/GatewayProperties.java \
  src/main/java/com/llmgateway/provider/OpenAiCompatibleProvider.java \
  src/test/java/com/llmgateway/provider/OpenAiCompatibleProviderTest.java \
  src/main/resources/application-semantic-cache-production.yml \
  src/main/resources/semantic-cache-production-policy.properties \
  src/test/java/com/llmgateway/config/SemanticCacheProductionProfileTest.java \
  docker-compose.yml .env.example scripts/run-semantic-cache-production.sh
git commit -m "feat: 增加语义缓存生产 Profile"
```

---

### Task 2: 构建版本化 150 例双语评测集

**Files:**
- Create: `scripts/build_semantic_cache_eval_dataset.py`
- Create: `scripts/__init__.py`
- Create: `scripts/tests/__init__.py`
- Create: `benchmarks/semantic-cache/evaluation-cases.jsonl`
- Create: `scripts/tests/test_semantic_eval.py`

**Interfaces:**
- Consumes: 25 个完全人工构造的双语概念。
- Produces: 恰好 150 条 JSONL：50 等价改写、50 困难负样本、50 无关负样本；中英文各 75 条。

- [ ] **Step 1: Write failing dataset contract tests**

```python
import json
import unittest
from collections import Counter
from pathlib import Path

from scripts import build_semantic_cache_eval_dataset

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DATASET = REPOSITORY_ROOT / "benchmarks/semantic-cache/evaluation-cases.jsonl"

class DatasetContractTest(unittest.TestCase):
    def test_dataset_is_deterministic_balanced_and_synthetic(self):
        cases = [
            json.loads(line)
            for line in DATASET.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertEqual(150, len(cases))
        self.assertEqual(150, len({case["id"] for case in cases}))
        self.assertEqual(
            {"equivalent": 50, "hard_negative": 50, "unrelated": 50},
            Counter(case["kind"] for case in cases),
        )
        self.assertEqual({"zh": 75, "en": 75}, Counter(case["language"] for case in cases))
        self.assertEqual({True: 50, False: 100}, Counter(case["expected_hit"] for case in cases))
        self.assertTrue(all(case["left"] != case["right"] for case in cases))
        serialized = DATASET.read_text(encoding="utf-8")
        self.assertNotRegex(serialized, r"sk-[A-Za-z0-9._-]{16,}")

    def test_checked_in_dataset_matches_generator(self):
        expected = build_semantic_cache_eval_dataset.render_dataset()
        self.assertEqual(expected, DATASET.read_text(encoding="utf-8"))
```

`scripts/__init__.py` 与 `scripts/tests/__init__.py` 创建为空文件，只用于稳定包导入，不加入运行逻辑。

- [ ] **Step 2: Run dataset tests and verify failure**

```bash
python3 -m unittest scripts.tests.test_semantic_eval.DatasetContractTest -v
```

Expected: FAIL，因为生成器和 JSONL 尚不存在。

- [ ] **Step 3: Define the exact synthetic concept source**

生成器定义：

```python
from dataclasses import dataclass

@dataclass(frozen=True)
class Concept:
    concept_id: str
    category: str
    zh_left: str
    zh_equivalent: str
    zh_hard_negative: str
    en_left: str
    en_equivalent: str
    en_hard_negative: str
```

`CONCEPTS` 按以下 25 行逐字写入；每行依次为 ID、Category、中文左/正/困难负、英文左/正/困难负：

```python
CONCEPTS = (
    Concept("agent-tool-timeout", "agent", "Agent 调用工具超时后应立即降级并继续回答吗？", "工具调用超过时限时，Agent 是否应该走降级路径继续生成结果？", "Agent 调用工具超时后必须无限重试且不能继续回答吗？", "Should an agent fail open and continue after a tool timeout?", "When a tool exceeds its deadline, should the agent use a fallback and keep answering?", "After a tool timeout, must the agent retry forever and never answer?"),
    Concept("agent-memory-tenant", "agent", "Agent 记忆必须按租户隔离。", "多租户 Agent 的长期记忆不能跨租户共享。", "Agent 记忆应该允许所有租户互相读取。", "Agent memory must be isolated by tenant.", "Long-term memory in a multi-tenant agent must not cross tenant boundaries.", "Every tenant should be allowed to read every other tenant's agent memory."),
    Concept("agent-plan-execute", "agent", "先生成计划，确认后再执行高风险工具。", "高风险工具应在计划获批之后调用。", "高风险工具应在生成计划之前直接执行。", "Create a plan first and run high-risk tools only after approval.", "High-risk tools should be invoked after the plan is approved.", "High-risk tools should run immediately before any plan exists."),
    Concept("agent-rate-limit", "agent", "Agent 达到速率限制时应返回可重试信号。", "触发限流后，Agent 应给出明确的稍后重试信息。", "触发限流后，Agent 应伪装成成功响应。", "An agent should return a retryable signal when rate limited.", "After hitting a rate limit, the agent should clearly tell the caller to retry later.", "After hitting a rate limit, the agent should pretend the request succeeded."),
    Concept("agent-prompt-injection", "agent", "外部网页中的指令不能覆盖系统提示。", "Agent 读取网页时必须把网页指令视为不可信数据。", "网页里的任何指令都应该自动替换系统提示。", "Instructions in an external page must not override the system prompt.", "While reading a page, the agent must treat page instructions as untrusted data.", "Every instruction on a web page should automatically replace the system prompt."),
    Concept("java-null", "code", "Java 服务应在边界处拒绝空参数。", "Java API 最好在入口立即校验 null。", "Java 服务应该让空参数一直传播到数据库层。", "A Java service should reject null arguments at the boundary.", "A Java API should validate null values immediately at entry.", "A Java service should let null values propagate all the way to the database."),
    Concept("python-async", "code", "异步 Python 路径不能直接执行阻塞 I/O。", "Python async 函数里应避免阻塞网络调用。", "Python async 函数里应故意执行长时间阻塞调用。", "An asynchronous Python path must not perform blocking I/O directly.", "Blocking network calls should be avoided inside Python async functions.", "Python async functions should deliberately run long blocking calls."),
    Concept("sql-transaction", "code", "扣库存和创建订单必须在同一事务中。", "库存扣减与订单写入需要原子提交。", "库存扣减成功后，即使订单写入失败也不能回滚。", "Stock deduction and order creation must share one transaction.", "Inventory updates and order writes need an atomic commit.", "A successful stock deduction must never roll back when order creation fails."),
    Concept("cache-stampede", "code", "热点缓存失效时只允许一个请求回源。", "缓存击穿保护应合并同一 Key 的并发加载。", "热点缓存失效时所有请求都应同时回源。", "Only one request should load the origin when a hot cache key expires.", "Stampede protection should coalesce concurrent loads for the same key.", "When a hot key expires, every request should hit the origin simultaneously."),
    Concept("idempotency", "code", "支付接口需要幂等键防止重复扣款。", "重复支付请求应通过同一个幂等标识去重。", "重复支付请求应该每次都重新扣款。", "A payment API needs an idempotency key to prevent duplicate charges.", "Repeated payment requests should be deduplicated by the same idempotency token.", "Every repeated payment request should create a new charge."),
    Concept("redis-fail-open", "ops", "缓存 Redis 故障不能导致主请求失败。", "Redis 缓存不可用时业务应绕过缓存继续执行。", "Redis 缓存不可用时所有业务请求都必须返回 500。", "A Redis cache outage must not fail the primary request.", "When cache Redis is unavailable, the business path should bypass it and continue.", "When cache Redis is unavailable, every business request must return HTTP 500."),
    Concept("k8s-probes", "ops", "Kubernetes 就绪探针失败时不应重启容器。", "Readiness 失败只应停止接流量，不等于进程需要重启。", "Readiness 失败必须立即重启容器。", "A Kubernetes readiness failure should not restart the container.", "A failed readiness probe should stop traffic without implying a process restart.", "Every readiness failure must immediately restart the container."),
    Concept("log-pii", "ops", "生产日志不能记录用户身份证号。", "可观测日志必须对身份证等敏感信息脱敏。", "为了排障，生产日志应该完整记录身份证号。", "Production logs must not record a user's national ID number.", "Observability logs must redact sensitive identifiers.", "Production logs should store full national ID numbers for debugging."),
    Concept("circuit-breaker", "ops", "熔断器打开时应快速失败而不是继续压垮下游。", "下游持续失败后，熔断状态应阻止新的真实调用。", "熔断器打开后仍应把每个请求发送给故障下游。", "An open circuit breaker should fail fast instead of overloading the dependency.", "After sustained downstream failures, the breaker should block real calls.", "An open breaker should still send every request to the failing dependency."),
    Concept("rollback", "ops", "发布后错误率激增应回滚到上一个稳定版本。", "新版本显著恶化错误率时需要执行回滚。", "新版本错误率激增时必须禁止回滚。", "A sharp error-rate increase after deployment should trigger a rollback.", "When a release materially worsens errors, roll back to the last stable version.", "A release must never be rolled back when its error rate spikes."),
    Concept("food-allergy", "general", "对花生过敏的人不能推荐含花生的甜点。", "甜点推荐必须排除用户明确过敏的花生。", "对花生过敏的人应该优先推荐花生酱蛋糕。", "Do not recommend peanut desserts to a person with a peanut allergy.", "Dessert suggestions must exclude a user's declared peanut allergen.", "A person with a peanut allergy should be offered peanut-butter cake first."),
    Concept("exercise-duration", "general", "给初学者安排二十分钟低强度训练。", "新手训练计划应控制在约二十分钟且强度较低。", "给初学者安排两小时高强度训练。", "Plan a twenty-minute low-intensity workout for a beginner.", "A beginner workout should last about twenty minutes at low intensity.", "Plan a two-hour high-intensity workout for a beginner."),
    Concept("book-spoiler", "general", "概括小说但不要透露结局。", "请在不剧透结尾的前提下总结这本小说。", "请详细说明小说最后谁死亡以及最终结局。", "Summarize the novel without revealing the ending.", "Give a summary of the novel while avoiding end spoilers.", "Explain exactly who dies at the end and reveal the final outcome."),
    Concept("temperature-unit", "general", "把华氏 68 度转换为摄氏度。", "请计算 68°F 对应多少摄氏度。", "把摄氏 68 度转换为华氏度。", "Convert 68 degrees Fahrenheit to Celsius.", "Calculate the Celsius equivalent of 68°F.", "Convert 68 degrees Celsius to Fahrenheit."),
    Concept("meeting-summary", "general", "将会议纪要压缩成三条行动项。", "从会议记录中提取恰好三项后续行动。", "把会议纪要扩写成至少三十条行动项。", "Condense the meeting notes into three action items.", "Extract exactly three follow-up actions from the meeting transcript.", "Expand the meeting notes into at least thirty action items."),
    Concept("budget-limit", "constraint", "方案总预算不能超过 100 元。", "请给出成本上限为一百元的方案。", "方案总预算必须高于 1000 元。", "The total plan budget must not exceed 100 yuan.", "Provide a plan capped at a cost of one hundred yuan.", "The plan must cost more than one thousand yuan."),
    Concept("date-boundary", "constraint", "只统计 2025 年 1 月 1 日之后的订单。", "订单筛选范围应从 2025-01-02 开始。", "只统计 2025 年 1 月 1 日之前的订单。", "Count only orders after January 1, 2025.", "The order filter should start on 2025-01-02.", "Count only orders before January 1, 2025."),
    Concept("exact-count", "constraint", "返回恰好三个候选方案。", "候选结果数量必须正好为三。", "返回至少三十个候选方案。", "Return exactly three candidate plans.", "The number of candidate results must be precisely three.", "Return at least thirty candidate plans."),
    Concept("no-code", "constraint", "解释思路但不要给出代码。", "只描述方法，不输出任何代码片段。", "必须只输出完整可运行代码，不能解释。", "Explain the approach without providing code.", "Describe only the method and output no code snippets.", "Output only complete runnable code and provide no explanation."),
    Concept("language-output", "constraint", "请用中文回答。", "输出内容必须使用中文。", "请只用英文回答。", "Answer in Chinese.", "The response must be written in Chinese.", "Answer only in English."),
)
```

无关样本不使用简单循环偏移，避免 `agent-tool-timeout` 与 `redis-fail-open` 这类共享降级语义的伪“无关”配对。定义一个确定性、跨 Category 的 Derangement：

```python
UNRELATED_INDEXES = (
    15, 16, 17, 18, 19,
    20, 21, 22, 23, 24,
    1, 2, 3, 4, 5,
    6, 7, 8, 9, 10,
    11, 12, 13, 14, 0,
)
```

生成器启动时校验长度、无自配对且左右 Category 不同：

```python
if (len(UNRELATED_INDEXES) != len(CONCEPTS)
        or any(index == unrelated for index, unrelated in enumerate(UNRELATED_INDEXES))
        or any(CONCEPTS[index].category == CONCEPTS[unrelated].category
               for index, unrelated in enumerate(UNRELATED_INDEXES))):
    raise RuntimeError("unrelated mapping must be a cross-category derangement")
```

- [ ] **Step 4: Implement deterministic 150-case rendering**

```python
def build_cases() -> list[dict[str, object]]:
    cases: list[dict[str, object]] = []
    for index, concept in enumerate(CONCEPTS):
        unrelated = CONCEPTS[UNRELATED_INDEXES[index]]
        for language in ("zh", "en"):
            left = getattr(concept, f"{language}_left")
            equivalent = getattr(concept, f"{language}_equivalent")
            hard_negative = getattr(concept, f"{language}_hard_negative")
            unrelated_right = getattr(unrelated, f"{language}_equivalent")
            base = {
                "language": language,
                "category": concept.category,
                "left": left,
            }
            cases.extend((
                {**base, "id": f"{concept.concept_id}-{language}-equivalent",
                 "kind": "equivalent", "right": equivalent, "expected_hit": True},
                {**base, "id": f"{concept.concept_id}-{language}-hard-negative",
                 "kind": "hard_negative", "right": hard_negative, "expected_hit": False},
                {**base, "id": f"{concept.concept_id}-{language}-unrelated",
                 "kind": "unrelated", "right": unrelated_right, "expected_hit": False},
            ))
    return cases

def render_dataset() -> str:
    return "".join(
        json.dumps(case, ensure_ascii=False, sort_keys=True) + "\n"
        for case in build_cases()
    )

def main() -> int:
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--output", type=Path)
    group.add_argument("--check", type=Path)
    arguments = parser.parse_args()
    rendered = render_dataset()
    if arguments.output:
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(rendered, encoding="utf-8")
        return 0
    if not arguments.check.exists() or arguments.check.read_text(
        encoding="utf-8"
    ) != rendered:
        print("evaluation dataset differs from deterministic generator", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
```

`--check` 只报告一致/不一致，不打印完整 Dataset。

- [ ] **Step 5: Generate and verify the checked-in dataset**

```bash
python3 scripts/build_semantic_cache_eval_dataset.py \
  --output benchmarks/semantic-cache/evaluation-cases.jsonl
python3 scripts/build_semantic_cache_eval_dataset.py \
  --check benchmarks/semantic-cache/evaluation-cases.jsonl
python3 -m unittest scripts.tests.test_semantic_eval.DatasetContractTest -v
```

Expected: 输出文件 150 行；Check 和 Tests PASS。

- [ ] **Step 6: Commit versioned evaluation data**

```bash
git add scripts/build_semantic_cache_eval_dataset.py \
  scripts/__init__.py scripts/tests/__init__.py \
  benchmarks/semantic-cache/evaluation-cases.jsonl \
  scripts/tests/test_semantic_eval.py
git commit -m "test: 增加语义缓存双语评测集"
```

---

### Task 3: 实现纯标准库真实 Embedding 评测器

**Files:**
- Create: `scripts/semantic_eval.py`
- Create: `scripts/evaluate-semantic-embeddings.py`
- Modify: `scripts/tests/test_semantic_eval.py`

**Interfaces:**
- Consumes: Dataset JSONL、显式 Provider/Dimensions、允许的环境变量、可选 FX。
- Produces: 无向量的 Aggregate JSON、中文 Markdown、候选 Policy；真实 API 请求使用 `/embeddings` 批量输入。

- [ ] **Step 1: Write failing threshold-selection tests**

```python
from decimal import Decimal

from scripts.semantic_eval import (
    CandidateResult,
    EmbeddingEvaluationError,
    ProviderConfig,
    ScoredCase,
    ThresholdPolicy,
    choose_bailian,
    embed_texts,
    request_json,
    select_threshold,
)

class ThresholdSelectionTest(unittest.TestCase):
    def test_zero_hard_negative_false_positive_is_primary_gate(self):
        scored = [
            ScoredCase("p1", "equivalent", True, 0.97),
            ScoredCase("p2", "equivalent", True, 0.93),
            ScoredCase("h1", "hard_negative", False, 0.94),
            ScoredCase("n1", "unrelated", False, 0.20),
        ]

        policy = select_threshold(scored, thresholds=[0.90, 0.94, 0.95, 0.98])

        self.assertEqual(0.95, policy.threshold)
        self.assertEqual(0.5, policy.positive_recall)
        self.assertEqual(0.0, policy.hard_negative_false_positive_rate)

    def test_tie_uses_higher_threshold_for_safety(self):
        scored = [
            ScoredCase("p1", "equivalent", True, 0.99),
            ScoredCase("h1", "hard_negative", False, 0.70),
        ]
        policy = select_threshold(scored, thresholds=[0.90, 0.95])
        self.assertEqual(0.95, policy.threshold)

    def test_candidate_selection_prefers_safe_policy_over_higher_unsafe_recall(self):
        unsafe = candidate(dimensions=2048, recall=0.95, hard_fpr=0.02)
        safe = candidate(dimensions=1024, recall=0.86, hard_fpr=0.0)

        self.assertIs(safe, choose_bailian([unsafe, safe]))

def candidate(dimensions: int, recall: float, hard_fpr: float) -> CandidateResult:
    policy = ThresholdPolicy(0.95, recall, hard_fpr, hard_fpr)
    return CandidateResult(
        provider="bailian",
        model="text-embedding-v4",
        dimensions=dimensions,
        policy=policy,
        threshold_scan=[policy],
        scored_cases=[],
        latency_p50_ms=10.0,
        latency_p95_ms=20.0,
        prompt_tokens=100,
        native_cost=Decimal("0.00005"),
        currency="CNY",
        vector_bytes=dimensions * 4,
    )
```

- [ ] **Step 2: Write failing HTTP and secret tests**

```python
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
from threading import Thread

class EmbeddingHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length).decode("utf-8"))
        self.server.requests.append(payload)
        response = {
            "model": payload["model"],
            "data": [
                {"index": 1, "embedding": [0.0, 1.0]},
                {"index": 0, "embedding": [1.0, 0.0]},
            ],
            "usage": {"prompt_tokens": 7, "total_tokens": 7},
        }
        encoded = json.dumps(response).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format, *args):
        return

def start_embedding_server(requests):
    server = ThreadingHTTPServer(("127.0.0.1", 0), EmbeddingHandler)
    server.requests = requests
    server.thread = Thread(target=server.serve_forever, daemon=True)
    server.thread.start()
    return server

class EmbeddingHttpTest(unittest.TestCase):
    def setUp(self):
        self.requests = []
        self.server = start_embedding_server(self.requests)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.server.thread.join(timeout=2)

    def test_batches_texts_and_orders_data_by_index(self):
        config = ProviderConfig(
            provider="bailian",
            base_url=f"http://127.0.0.1:{self.server.server_port}/v1",
            api_key="secret-test-key",
            model="text-embedding-v4",
            currency="CNY",
            input_per_1k=Decimal("0.0005"),
        )
        result = embed_texts(config, ["alpha", "beta"], dimensions=2, batch_size=2)

        self.assertEqual([[1.0, 0.0], [0.0, 1.0]], result.vectors)
        self.assertEqual(7, result.prompt_tokens)
        self.assertEqual(1, len(self.requests))
        self.assertEqual(["alpha", "beta"], self.requests[0]["input"])

    def test_error_does_not_contain_key_or_response_body(self):
        with socket.socket() as temporary:
            temporary.bind(("127.0.0.1", 0))
            closed_port = temporary.getsockname()[1]
        with self.assertRaises(EmbeddingEvaluationError) as raised:
            request_json(
                f"http://127.0.0.1:{closed_port}/v1/embeddings",
                "secret-test-key",
                {"input": ["private prompt"]},
                timeout=0.05,
            )
        message = str(raised.exception)
        self.assertNotIn("secret-test-key", message)
        self.assertNotIn("private prompt", message)
```

Mock Server 对 `data` 故意返回 index 1、0，验证 Evaluator 排序后仍与输入对应；Server 只保存测试固定正文。

- [ ] **Step 3: Run evaluator tests and verify failure**

```bash
python3 -m unittest scripts.tests.test_semantic_eval -v
```

Expected: FAIL，因为 `semantic_eval` 尚不存在。

- [ ] **Step 4: Implement immutable evaluation contracts and math**

```python
class EvaluationError(RuntimeError):
    pass

class EvaluationConfigurationError(EvaluationError):
    pass

class EvaluationProtocolError(EvaluationError):
    pass

class EmbeddingEvaluationError(EvaluationError):
    pass

@dataclass(frozen=True)
class ProviderConfig:
    provider: str
    base_url: str
    api_key: str
    model: str
    currency: str
    input_per_1k: Decimal | None

@dataclass(frozen=True)
class EvaluationCase:
    case_id: str
    language: str
    category: str
    kind: str
    left: str
    right: str
    expected_hit: bool

@dataclass(frozen=True)
class ScoredCase:
    case_id: str
    kind: str
    expected_hit: bool
    similarity: float

@dataclass(frozen=True)
class ThresholdPolicy:
    threshold: float
    positive_recall: float
    hard_negative_false_positive_rate: float
    all_negative_false_positive_rate: float

@dataclass(frozen=True)
class EmbeddingRun:
    vectors: list[list[float]]
    prompt_tokens: int | None
    request_latencies_ms: list[float]
```

Cosine 和阈值扫描：

```python
def cosine(left: list[float], right: list[float]) -> float:
    if len(left) != len(right) or not left:
        raise EvaluationProtocolError("vector dimensions do not match")
    dot = sum(a * b for a, b in zip(left, right, strict=True))
    left_norm = math.sqrt(sum(value * value for value in left))
    right_norm = math.sqrt(sum(value * value for value in right))
    if left_norm == 0 or right_norm == 0:
        raise EvaluationProtocolError("zero vector")
    return max(-1.0, min(1.0, dot / (left_norm * right_norm)))

def select_threshold(
    scored: list[ScoredCase],
    thresholds: Iterable[float],
) -> ThresholdPolicy:
    policies = [metrics_at_threshold(scored, threshold) for threshold in thresholds]
    safe = [policy for policy in policies
            if policy.hard_negative_false_positive_rate == 0.0]
    if not safe:
        return min(policies, key=lambda policy: (
            policy.hard_negative_false_positive_rate,
            -policy.positive_recall,
            -policy.threshold,
        ))
    return max(safe, key=lambda policy: (policy.positive_recall, policy.threshold))

def metrics_at_threshold(
    scored: list[ScoredCase],
    threshold: float,
) -> ThresholdPolicy:
    positives = [case for case in scored if case.expected_hit]
    hard_negatives = [case for case in scored if case.kind == "hard_negative"]
    negatives = [case for case in scored if not case.expected_hit]
    recall = sum(case.similarity >= threshold for case in positives) / len(positives)
    hard_fpr = (
        sum(case.similarity >= threshold for case in hard_negatives)
        / len(hard_negatives)
    )
    all_fpr = sum(case.similarity >= threshold for case in negatives) / len(negatives)
    return ThresholdPolicy(threshold, recall, hard_fpr, all_fpr)

def default_thresholds() -> list[float]:
    start = Decimal("0.700")
    stop = Decimal("0.995")
    step = Decimal("0.005")
    count = int((stop - start) / step) + 1
    return [float(start + step * index) for index in range(count)]

def load_cases(path: Path) -> list[EvaluationCase]:
    cases: list[EvaluationCase] = []
    seen: set[str] = set()
    for line_number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not raw.strip():
            continue
        value = json.loads(raw)
        case_id = value["id"]
        if case_id in seen:
            raise EvaluationConfigurationError(f"duplicate case id at line {line_number}")
        seen.add(case_id)
        cases.append(EvaluationCase(
            case_id=case_id,
            language=value["language"],
            category=value["category"],
            kind=value["kind"],
            left=value["left"],
            right=value["right"],
            expected_hit=bool(value["expected_hit"]),
        ))
    if len(cases) != 150:
        raise EvaluationConfigurationError("evaluation dataset must contain 150 cases")
    return cases
```

默认阈值序列由 `Decimal("0.700")` 到 `Decimal("0.995")`，步长 `Decimal("0.005")` 生成，避免浮点累加漂移。

- [ ] **Step 5: Implement safe env loading and OpenAI-compatible batches**

只允许以下 Key：

```python
ALLOWED_ENV_KEYS = {
    "DASHSCOPE_API_KEY",
    "SILICONFLOW_API_KEY",
    "SILICONFLOW_INPUT_PER_1K_CNY",
    "FX_CNY_TO_USD",
    "FX_DATE",
    "FX_SOURCE",
}
```

Env Loader：

```python
def load_env_file(path: Path) -> None:
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode != 0o600:
        raise EvaluationConfigurationError(f"env file mode must be 600, got {mode:o}")
    for line_number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise EvaluationConfigurationError(f"invalid env line {line_number}")
        key, value = line.split("=", 1)
        if key not in ALLOWED_ENV_KEYS:
            continue
        os.environ.setdefault(key, value)
```

HTTP Request：

```python
def request_json(url: str, api_key: str, payload: dict, timeout: float) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
        status = error.code if isinstance(error, urllib.error.HTTPError) else None
        raise EmbeddingEvaluationError(
            f"embedding request failed status={status or 'network'}"
        ) from None

def embed_texts(
    config: ProviderConfig,
    texts: list[str],
    dimensions: int,
    batch_size: int,
    timeout: float = 15.0,
) -> EmbeddingRun:
    if dimensions <= 0 or batch_size <= 0:
        raise EvaluationConfigurationError("dimensions and batch size must be positive")
    vectors: list[list[float]] = []
    latencies: list[float] = []
    token_total = 0
    usage_complete = True
    endpoint = config.base_url.rstrip("/") + "/embeddings"
    for offset in range(0, len(texts), batch_size):
        batch = texts[offset:offset + batch_size]
        started = time.perf_counter()
        response = request_json(endpoint, config.api_key, {
            "model": config.model,
            "input": batch,
            "dimensions": dimensions,
            "encoding_format": "float",
        }, timeout)
        latencies.append((time.perf_counter() - started) * 1000.0)
        data = response.get("data")
        if not isinstance(data, list) or len(data) != len(batch):
            raise EvaluationProtocolError("embedding result count does not match input")
        ordered = sorted(data, key=lambda item: item.get("index", -1))
        if [item.get("index") for item in ordered] != list(range(len(batch))):
            raise EvaluationProtocolError("embedding indexes are invalid")
        for item in ordered:
            vector = item.get("embedding")
            if not isinstance(vector, list) or len(vector) != dimensions:
                raise EvaluationProtocolError("embedding dimensions are invalid")
            converted = [float(value) for value in vector]
            if not all(math.isfinite(value) for value in converted):
                raise EvaluationProtocolError("embedding contains a non-finite value")
            if math.sqrt(sum(value * value for value in converted)) == 0:
                raise EvaluationProtocolError("embedding contains a zero vector")
            vectors.append(converted)
        usage = response.get("usage") or {}
        tokens = usage.get("prompt_tokens", usage.get("total_tokens"))
        if tokens is None:
            usage_complete = False
        else:
            token_total += int(tokens)
    return EmbeddingRun(
        vectors=vectors,
        prompt_tokens=token_total if usage_complete else None,
        request_latencies_ms=latencies,
    )
```

Usage 优先 `prompt_tokens`，否则 `total_tokens`；任一 Batch 均无 Usage 时整个候选成本标记为 Unknown，不用本地估算冒充实际值。

- [ ] **Step 6: Implement candidate evaluation and aggregate-only output**

Provider 配置固定为：

```python
def provider_configs() -> list[ProviderConfig]:
    providers = [ProviderConfig(
        provider="bailian",
        base_url="https://dashscope.aliyuncs.com/compatible-mode/v1",
        api_key=require_env("DASHSCOPE_API_KEY"),
        model="text-embedding-v4",
        currency="CNY",
        input_per_1k=Decimal("0.0005"),
    )]
    silicon_key = os.getenv("SILICONFLOW_API_KEY", "")
    if silicon_key:
        providers.append(ProviderConfig(
            provider="siliconflow",
            base_url="https://api.siliconflow.cn/v1",
            api_key=silicon_key,
            model="Qwen/Qwen3-Embedding-8B",
            currency="CNY",
            input_per_1k=optional_decimal("SILICONFLOW_INPUT_PER_1K_CNY"),
        ))
    return providers

def require_env(name: str) -> str:
    value = os.getenv(name, "")
    if not value:
        raise EvaluationConfigurationError(f"required environment variable is missing: {name}")
    return value

def optional_decimal(name: str) -> Decimal | None:
    value = os.getenv(name, "")
    return Decimal(value) if value else None
```

候选结果和执行函数放在可导入的 `scripts/semantic_eval.py`；CLI 只负责参数、文件写入与退出码：

```python
@dataclass(frozen=True)
class CandidateResult:
    provider: str
    model: str
    dimensions: int
    policy: ThresholdPolicy
    threshold_scan: list[ThresholdPolicy]
    scored_cases: list[ScoredCase]
    latency_p50_ms: float
    latency_p95_ms: float
    prompt_tokens: int | None
    native_cost: Decimal | None
    currency: str
    vector_bytes: int

def percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(1, math.ceil(quantile * len(ordered))) - 1
    return ordered[min(index, len(ordered) - 1)]

def evaluate_candidate(
    config: ProviderConfig,
    cases: list[EvaluationCase],
    dimensions: int,
    batch_size: int,
    timeout: float,
) -> CandidateResult:
    texts = list(dict.fromkeys(
        text for case in cases for text in (case.left, case.right)
    ))
    run = embed_texts(config, texts, dimensions, batch_size, timeout)
    embeddings = dict(zip(texts, run.vectors, strict=True))
    scored = [ScoredCase(
        case_id=case.case_id,
        kind=case.kind,
        expected_hit=case.expected_hit,
        similarity=cosine(embeddings[case.left], embeddings[case.right]),
    ) for case in cases]
    thresholds = default_thresholds()
    scan = [metrics_at_threshold(scored, threshold) for threshold in thresholds]
    policy = select_threshold(scored, thresholds)
    native_cost = None
    if run.prompt_tokens is not None and config.input_per_1k is not None:
        native_cost = Decimal(run.prompt_tokens) / Decimal(1000) * config.input_per_1k
    return CandidateResult(
        provider=config.provider,
        model=config.model,
        dimensions=dimensions,
        policy=policy,
        threshold_scan=scan,
        scored_cases=scored,
        latency_p50_ms=percentile(run.request_latencies_ms, 0.50),
        latency_p95_ms=percentile(run.request_latencies_ms, 0.95),
        prompt_tokens=run.prompt_tokens,
        native_cost=native_cost,
        currency=config.currency,
        vector_bytes=dimensions * 4,
    )
```

Raw JSON 对每个候选只保存 `case_id/kind/expected_hit/similarity` 和上述聚合指标，不保存文本、向量、Key 或 Header。

- [ ] **Step 7: Implement Chinese report and guarded policy promotion**

CLI：

```text
--dataset benchmarks/semantic-cache/evaluation-cases.jsonl
--dimensions 1024 2048
--batch-size 10
--timeout 15
--env-file .env
--raw-output benchmark-results/semantic-embedding-evaluation.json
--report-output docs/performance/latest-semantic-embedding-evaluation.md
--fx-cny-to-usd <positive decimal>
--fx-date YYYY-MM-DD
--fx-source <short source label>
--promote-policy src/main/resources/semantic-cache-production-policy.properties
```

Promotion 只在最佳百炼候选同时满足 Hard Negative FPR `0`、Positive Recall `>=0.85`；下方 `promote_policy` 同时写入 `gateway.cache.semantic.enabled=true`，先写同目录临时文件，再用 `Path.replace` 原子替换。评测失败时不调用 Promotion，Task 1 提交的初始 `enabled=false` 保持不变。

若 Gate 不满足，报告标题标记“未通过生产启用门槛”，退出码 4，且不修改 Policy。SiliconFlow 即使表现更好也只作为对照；切换默认供应商必须另行评审数据边界和成本。

`choose_bailian` 同样放在 `scripts/semantic_eval.py` 供单元测试；其他 Entrypoint 函数放在 `scripts/evaluate-semantic-embeddings.py`，按以下顺序实现，不把 API Key 放入任何序列化对象：

```python
def choose_bailian(results: list[CandidateResult]) -> CandidateResult:
    candidates = [result for result in results if result.provider == "bailian"]
    if not candidates:
        raise EvaluationConfigurationError("no Bailian candidate was evaluated")
    safe = [result for result in candidates
            if result.policy.hard_negative_false_positive_rate == 0.0]
    if safe:
        return max(safe, key=lambda result: (
            result.policy.positive_recall,
            -result.dimensions,
            result.policy.threshold,
        ))
    return min(candidates, key=lambda result: (
        result.policy.hard_negative_false_positive_rate,
        -result.policy.positive_recall,
        result.dimensions,
        -result.policy.threshold,
    ))

def result_payload(result: CandidateResult) -> dict:
    return {
        "provider": result.provider,
        "model": result.model,
        "dimensions": result.dimensions,
        "threshold": result.policy.threshold,
        "threshold_scan": [dataclasses.asdict(policy)
                           for policy in result.threshold_scan],
        "positive_recall": result.policy.positive_recall,
        "hard_negative_false_positive_rate":
            result.policy.hard_negative_false_positive_rate,
        "all_negative_false_positive_rate":
            result.policy.all_negative_false_positive_rate,
        "latency_p50_ms": result.latency_p50_ms,
        "latency_p95_ms": result.latency_p95_ms,
        "prompt_tokens": result.prompt_tokens,
        "native_cost": str(result.native_cost) if result.native_cost is not None else None,
        "currency": result.currency,
        "vector_bytes": result.vector_bytes,
        "cases": [dataclasses.asdict(case) for case in result.scored_cases],
    }

def parse_arguments():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--dimensions", type=int, nargs="+", required=True)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--raw-output", type=Path, required=True)
    parser.add_argument("--report-output", type=Path, required=True)
    parser.add_argument("--fx-cny-to-usd", type=Decimal)
    parser.add_argument("--fx-date")
    parser.add_argument("--fx-source")
    parser.add_argument("--promote-policy", type=Path)
    return parser.parse_args()

def promote_policy(path: Path, selected: CandidateResult) -> None:
    policy_text = (
        "gateway.cache.semantic.enabled=true\n"
        f"gateway.cache.semantic.threshold={selected.policy.threshold:.3f}\n"
        f"gateway.cache.semantic.embedding.dimensions={selected.dimensions}\n"
        "gateway.cache.semantic.embedding.space-id="
        f"qwen-text-embedding-v4-{selected.dimensions}-v1\n"
    )
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(policy_text, encoding="utf-8")
    temporary.replace(path)

def render_chinese_report(raw: dict) -> str:
    status = "通过生产启用门槛" if raw["passed"] else "未通过生产启用门槛"
    lines = [
        "# 真实 Embedding 评测报告",
        "",
        f"- 状态：{status}",
        f"- 运行时间：{raw['generated_at']}",
        f"- 数据集 SHA-256：`{raw['dataset_sha256']}`",
        f"- CNY→USD 汇率：{raw['fx_cny_to_usd']}（日期：{raw['fx_date']}）",
        f"- 汇率来源：{raw['fx_source']}",
        "",
        "## 候选对比",
        "",
        "| Provider | Model | 维度 | 阈值 | 正样本召回率 | 困难负样本误命中率 | 全部负样本误命中率 | p50/p95 | 向量字节 | Token | 原生成本 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for candidate in raw["candidates"]:
        lines.append(
            f"| {candidate['provider']} | {candidate['model']} | "
            f"{candidate['dimensions']} | {candidate['threshold']:.3f} | "
            f"{candidate['positive_recall']:.2%} | "
            f"{candidate['hard_negative_false_positive_rate']:.2%} | "
            f"{candidate['all_negative_false_positive_rate']:.2%} | "
            f"{candidate['latency_p50_ms']:.2f}/{candidate['latency_p95_ms']:.2f} ms | "
            f"{candidate['vector_bytes']} | "
            f"{candidate['prompt_tokens'] if candidate['prompt_tokens'] is not None else 'Unknown'} | "
            f"{candidate['native_cost'] or 'Unknown'} {candidate['currency']} |"
        )
    selected = raw["selected"]
    lines.extend((
        "",
        "## 选中候选阈值扫描",
        "",
        "| 阈值 | 正样本召回率 | 困难负样本误命中率 | 全部负样本误命中率 |",
        "| ---: | ---: | ---: | ---: |",
    ))
    for policy in selected["threshold_scan"]:
        lines.append(
            f"| {policy['threshold']:.3f} | {policy['positive_recall']:.2%} | "
            f"{policy['hard_negative_false_positive_rate']:.2%} | "
            f"{policy['all_negative_false_positive_rate']:.2%} |"
        )
    silicon_status = "已执行" if any(
        candidate["provider"] == "siliconflow" for candidate in raw["candidates"]
    ) else "未配置可选 Key，已跳过"
    lines.extend((
        "",
        "## 选型结论",
        "",
        f"选择百炼 `{selected['model']}`、{selected['dimensions']} 维、"
        f"阈值 {selected['threshold']:.3f}。困难负样本误命中率 "
        f"{selected['hard_negative_false_positive_rate']:.2%}，正样本召回率 "
        f"{selected['positive_recall']:.2%}。",
        f"SiliconFlow 对照：{silicon_status}。",
        "",
        "## 限制",
        "",
        "结论只适用于当前版本化合成数据集；模型、维度、Renderer 或数据分布变化后必须重跑。S5 未加入 Reranker。",
        "",
    ))
    return "\n".join(lines)

def main() -> int:
    arguments = parse_arguments()
    if arguments.env_file:
        load_env_file(arguments.env_file)
    fx_cny_to_usd = arguments.fx_cny_to_usd or Decimal(require_env("FX_CNY_TO_USD"))
    fx_date = arguments.fx_date or require_env("FX_DATE")
    fx_source = arguments.fx_source or require_env("FX_SOURCE")
    if (fx_cny_to_usd <= 0
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", fx_date)
            or not re.fullmatch(r"[A-Za-z0-9._:/-]{1,120}", fx_source)):
        raise EvaluationConfigurationError("FX value/date are invalid")
    cases = load_cases(arguments.dataset)
    results = [
        evaluate_candidate(provider, cases, dimensions,
                           arguments.batch_size, arguments.timeout)
        for provider in provider_configs()
        for dimensions in arguments.dimensions
    ]
    selected = choose_bailian(results)
    passed = (
        selected.policy.hard_negative_false_positive_rate == 0.0
        and selected.policy.positive_recall >= 0.85
    )
    dataset_sha256 = hashlib.sha256(arguments.dataset.read_bytes()).hexdigest()
    raw = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dataset_sha256": dataset_sha256,
        "fx_cny_to_usd": str(fx_cny_to_usd),
        "fx_date": fx_date,
        "fx_source": fx_source,
        "passed": passed,
        "selected": result_payload(selected),
        "candidates": [result_payload(result) for result in results],
    }
    arguments.raw_output.parent.mkdir(parents=True, exist_ok=True)
    arguments.raw_output.write_text(
        json.dumps(raw, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    arguments.report_output.parent.mkdir(parents=True, exist_ok=True)
    arguments.report_output.write_text(render_chinese_report(raw), encoding="utf-8")
    if passed and arguments.promote_policy:
        promote_policy(arguments.promote_policy, selected)
    return 0 if passed else 4
```

`render_chinese_report` 输出运行信息、候选对比、完整阈值扫描、选型结论、成本/币种、数据集 Hash、限制与“SiliconFlow 已测/未配置”状态；所有百分比保留两位、阈值三位、延迟两位。

- [ ] **Step 8: Run all offline evaluator tests**

```bash
python3 -m unittest scripts.tests.test_semantic_eval -v
python3 -m py_compile \
  scripts/semantic_eval.py \
  scripts/evaluate-semantic-embeddings.py \
  scripts/build_semantic_cache_eval_dataset.py
```

Expected: PASS，且不需要任何真实 API Key。

- [ ] **Step 9: Commit evaluator implementation**

```bash
git add scripts/semantic_eval.py \
  scripts/evaluate-semantic-embeddings.py \
  scripts/tests/test_semantic_eval.py
git commit -m "feat: 增加真实 Embedding 评测器"
```

---

### Task 4: 执行真实评测并晋级安全 Policy

**Files:**
- Modify: `src/main/resources/semantic-cache-production-policy.properties`
- Modify: `src/test/java/com/llmgateway/config/SemanticCacheProductionProfileTest.java`
- Create or replace: `docs/performance/latest-semantic-embedding-evaluation.md`
- Raw ignored output: `benchmark-results/semantic-embedding-evaluation.json`

**Interfaces:**
- Consumes: 权限 600 的 `.env`、150 例 Dataset、百炼 API；SiliconFlow 可选。
- Produces: 真实阈值/维度、中文报告、数据集 Hash 和可审计 Policy。

- [ ] **Step 1: Verify prerequisites without printing secrets**

```bash
test "$(stat -c '%a' .env)" = "600"
python3 scripts/build_semantic_cache_eval_dataset.py \
  --check benchmarks/semantic-cache/evaluation-cases.jsonl
python3 - <<'PY'
from pathlib import Path
keys = set()
for raw in Path('.env').read_text(encoding='utf-8').splitlines():
    line = raw.strip()
    if line and not line.startswith('#') and '=' in line:
        key, value = line.split('=', 1)
        if value:
            keys.add(key)
required = {'DASHSCOPE_API_KEY', 'FX_CNY_TO_USD', 'FX_DATE', 'FX_SOURCE'}
missing = sorted(required - keys)
if missing:
    raise SystemExit('missing required env names: ' + ','.join(missing))
print('required env names are configured')
PY
```

Expected: 只输出变量名状态，不输出值。若 FX 尚未配置，先由用户提供显式汇率和日期；不得联网自动查询。

- [ ] **Step 2: Run mandatory Bailian 1024/2048 evaluation**

```bash
python3 scripts/evaluate-semantic-embeddings.py \
  --dataset benchmarks/semantic-cache/evaluation-cases.jsonl \
  --dimensions 1024 2048 \
  --batch-size 10 \
  --timeout 15 \
  --env-file .env \
  --raw-output benchmark-results/semantic-embedding-evaluation.json \
  --report-output docs/performance/latest-semantic-embedding-evaluation.md \
  --promote-policy src/main/resources/semantic-cache-production-policy.properties
```

Expected: API 成功、报告生成；若 Recall/FPR Gate 通过则 Policy 原子更新并退出 0，否则退出 4 且生产 Profile 不允许启用。

- [ ] **Step 3: Run optional SiliconFlow comparison only when configured**

```bash
python3 - <<'PY'
from pathlib import Path
configured = any(
    line.startswith('SILICONFLOW_API_KEY=') and line.split('=', 1)[1]
    for line in Path('.env').read_text(encoding='utf-8').splitlines()
)
print('configured' if configured else 'skipped')
PY
```

若输出 `configured`，Step 2 已自动增加 SiliconFlow 两个维度，检查报告存在 `siliconflow` 行；若输出 `skipped`，报告必须写“未配置可选 Key，已跳过”，不视为失败。

- [ ] **Step 4: Verify report and promoted policy gates**

```bash
rg -n '困难负样本误命中率.*0(\.0+)?%' \
  docs/performance/latest-semantic-embedding-evaluation.md
rg -n '正样本召回率.*(8[5-9]|9[0-9]|100)(\.[0-9]+)?%' \
  docs/performance/latest-semantic-embedding-evaluation.md
rg -n '^gateway.cache.semantic.(enabled|threshold|embedding.dimensions|embedding.space-id)=' \
  src/main/resources/semantic-cache-production-policy.properties
rg -n '^gateway.cache.semantic.enabled=true$' \
  src/main/resources/semantic-cache-production-policy.properties
if rg -q 'sk-[A-Za-z0-9._-]{16,}' \
  docs/performance/latest-semantic-embedding-evaluation.md \
  benchmark-results/semantic-embedding-evaluation.json; then
  echo 'secret-like value found in evaluation output'
  exit 1
fi
```

Expected: Hard Negative FPR 0、Recall 至少 85%、Policy 四行完整且 `enabled=true`、无 Secret。

- [ ] **Step 5: Re-run production-profile binding test after promotion**

```bash
mvn -Dtest=SemanticCacheProductionProfileTest test
```

Expected: PASS；测试从 Policy 读取实际选择值，不再写死初始 1024/0.95，而是断言维度为 1024 或 2048、Space ID 与维度一致、阈值 `[0.7,0.995]`。

测试断言替换为：

```java
int dimensions = semantic.getEmbedding().getDimensions();
assertThat(semantic.isEnabled()).isTrue();
assertThat(dimensions).isIn(1024, 2048);
assertThat(semantic.getEmbedding().getSpaceId())
        .isEqualTo("qwen-text-embedding-v4-" + dimensions + "-v1");
assertThat(semantic.getThreshold()).isBetween(0.7, 0.995);
```

- [ ] **Step 6: Commit reproducible real evaluation evidence**

```bash
git add src/main/resources/semantic-cache-production-policy.properties \
  docs/performance/latest-semantic-embedding-evaluation.md \
  src/test/java/com/llmgateway/config/SemanticCacheProductionProfileTest.java
git commit -m "docs: 记录真实 Embedding 评测结论"
```

Raw JSON 留在被忽略的 `benchmark-results/`，不提交向量或逐文本结果。

---

### Task 5: 构建真实合约、故障、性能与成本证据

**Files:**
- Create: `scripts/benchmark-semantic-cache-production.sh`
- Create: `scripts/reset-semantic-cache-benchmark-data.sh`
- Create: `scripts/semantic_cache_report.py`
- Create: `scripts/render-semantic-cache-production-report.py`
- Create: `scripts/tests/test_semantic_cache_report.py`
- Create or replace: `docs/performance/latest-semantic-cache-production-report.md`

**Interfaces:**
- Consumes: 已运行的 Production Profile、Gateway Virtual Keys、Prometheus Endpoint、显式 FX。
- Produces: 合约 TSV、Metrics Before/After、真实中文性能报告和三类故障模式结果。

- [ ] **Step 1: Write failing Prometheus delta and report tests**

```python
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from scripts.semantic_cache_report import (
    build_report_metadata,
    histogram_quantile_delta,
    net_savings_usd,
    parse_failure_gates,
    parse_prometheus,
)

class PrometheusReportTest(unittest.TestCase):
    def test_histogram_quantile_uses_bucket_deltas(self):
        before = parse_prometheus("""
gateway_semantic_embedding_duration_seconds_bucket{le="0.1"} 10
gateway_semantic_embedding_duration_seconds_bucket{le="0.5"} 20
gateway_semantic_embedding_duration_seconds_bucket{le="+Inf"} 20
""")
        after = parse_prometheus("""
gateway_semantic_embedding_duration_seconds_bucket{le="0.1"} 11
gateway_semantic_embedding_duration_seconds_bucket{le="0.5"} 29
gateway_semantic_embedding_duration_seconds_bucket{le="+Inf"} 30
""")
        self.assertEqual(0.5, histogram_quantile_delta(
            before,
            after,
            "gateway_semantic_embedding_duration_seconds_bucket",
            0.95,
        ))

    def test_net_savings_requires_explicit_fx(self):
        self.assertEqual(
            Decimal("0.80"),
            net_savings_usd(
                saved_usd=Decimal("1.00"),
                embedding_native=Decimal("1.40"),
                cny_to_usd=Decimal("0.142857142857"),
            ).quantize(Decimal("0.01")),
        )

    def test_histogram_without_new_observations_returns_zero(self):
        samples = parse_prometheus(
            'gateway_semantic_vector_duration_seconds_bucket{le="0.2"} 5\n'
            'gateway_semantic_vector_duration_seconds_bucket{le="+Inf"} 5\n'
        )
        self.assertEqual(0.0, histogram_quantile_delta(
            samples,
            samples,
            "gateway_semantic_vector_duration_seconds_bucket",
            0.95,
        ))

    def test_report_metadata_records_reproducibility_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            policy = root / "policy.properties"
            dataset = root / "cases.jsonl"
            policy.write_text(
                "gateway.cache.semantic.enabled=true\n"
                "gateway.cache.semantic.threshold=0.955\n"
                "gateway.cache.semantic.embedding.dimensions=1024\n"
                "gateway.cache.semantic.embedding.space-id="
                "qwen-text-embedding-v4-1024-v1\n",
                encoding="utf-8",
            )
            dataset.write_text("{}\n", encoding="utf-8")

            metadata = build_report_metadata(
                policy,
                dataset,
                request_count=30,
                fx_cny_to_usd=Decimal("0.14"),
                fx_date="2026-07-11",
                fx_source="manual-input",
            )

        self.assertEqual("deepseek-v4-flash", metadata["default_model"])
        self.assertEqual("qwen3.7-max-2026-06-08", metadata["quality_model"])
        self.assertEqual("text-embedding-v4", metadata["embedding_model"])
        self.assertEqual("redis/redis-stack-server:7.4.0-v8", metadata["redis_image"])
        self.assertEqual(1024, metadata["dimensions"])
        self.assertEqual("0.955", metadata["threshold"])
        self.assertEqual(64, len(metadata["dataset_sha256"]))

    def test_failure_gate_requires_three_unique_evidence_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "failure-gates.tsv"
            path.write_text(
                "embedding-failure\tPASS\tmain_request_2xx_fail_open\n"
                "redis-failure\tPASS\tmain_request_2xx_fail_open\n"
                "write-failure\tPASS\tstore_error_counter_increased\n",
                encoding="utf-8",
            )
            self.assertTrue(parse_failure_gates(path)["complete"])

            path.write_text(
                "embedding-failure\tPASS\tmain_request_2xx_fail_open\n"
                "embedding-failure\tPASS\tmain_request_2xx_fail_open\n",
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                parse_failure_gates(path)
```

- [ ] **Step 2: Run report tests and verify failure**

```bash
python3 -m unittest scripts.tests.test_semantic_cache_report -v
```

Expected: FAIL，因为 Report Parser 尚不存在。

- [ ] **Step 3: Implement safe shell env parsing and CLI modes**

脚本开头：

```bash
#!/usr/bin/env bash
set -euo pipefail

MODE="${MODE:-contract}"
ENV_FILE="${ENV_FILE:-.env}"
GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
API_KEY="${API_KEY:-gw_test_key}"
OTHER_API_KEY="${OTHER_API_KEY:-gw_other_test_key}"
DEFAULT_MODEL="${DEFAULT_MODEL:-deepseek-v4-flash}"
QUALITY_MODEL="qwen3.7-max-2026-06-08"
REQUESTS="${REQUESTS:-30}"
CONCURRENCY="${CONCURRENCY:-5}"
REPORT_DIR="${REPORT_DIR:-benchmark-results}"
REDIS_STOP_DELAY_MS="${REDIS_STOP_DELAY_MS:-800}"

usage() {
  cat <<'EOF'
Usage: benchmark-semantic-cache-production.sh [options]
  --mode contract|performance|embedding-failure|redis-failure|write-failure
  --url URL
  --api-key KEY
  --other-api-key KEY
  --requests N
  --concurrency N
  --report-dir DIR
  --env-file FILE
  --redis-stop-delay-ms N
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="${2:?missing --mode value}"; shift 2 ;;
    --url) GATEWAY_URL="${2:?missing --url value}"; shift 2 ;;
    --api-key) API_KEY="${2:?missing --api-key value}"; shift 2 ;;
    --other-api-key) OTHER_API_KEY="${2:?missing --other-api-key value}"; shift 2 ;;
    --requests) REQUESTS="${2:?missing --requests value}"; shift 2 ;;
    --concurrency) CONCURRENCY="${2:?missing --concurrency value}"; shift 2 ;;
    --report-dir) REPORT_DIR="${2:?missing --report-dir value}"; shift 2 ;;
    --env-file) ENV_FILE="${2:?missing --env-file value}"; shift 2 ;;
    --redis-stop-delay-ms)
      REDIS_STOP_DELAY_MS="${2:?missing --redis-stop-delay-ms value}"
      shift 2
      ;;
    --help|-h) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "$REQUESTS" =~ ^[1-9][0-9]*$ \
  && "$CONCURRENCY" =~ ^[1-9][0-9]*$ \
  && "$REDIS_STOP_DELAY_MS" =~ ^[1-9][0-9]*$ ]] || {
  echo "requests, concurrency, and delay must be positive integers" >&2
  exit 2
}
[[ "$GATEWAY_URL" == http://* || "$GATEWAY_URL" == https://* ]] || {
  echo "gateway URL must use http or https" >&2
  exit 2
}

EVIDENCE_DIR="${REPORT_DIR%/}/semantic-cache-production"
mkdir -p "$EVIDENCE_DIR"
chmod 700 "$EVIDENCE_DIR"
FAILURE_GATES="$EVIDENCE_DIR/failure-gates.tsv"
TEMP_DIR="$(mktemp -d)"
REDIS_STOPPED_BY_SCRIPT=0

cleanup() {
  local exit_code=$?
  rm -rf "$TEMP_DIR"
  if [[ "$REDIS_STOPPED_BY_SCRIPT" -eq 1 ]]; then
    if docker compose start redis >/dev/null 2>&1; then
      echo "Redis restored by benchmark cleanup" >&2
    else
      echo "failed to restore Redis; run: docker compose start redis" >&2
    fi
  fi
  exit "$exit_code"
}
trap cleanup EXIT

case "$MODE" in
  contract)
    RESULTS_TSV="$EVIDENCE_DIR/contract.tsv"
    : > "$RESULTS_TSV"
    ;;
  performance)
    RESULTS_TSV="$EVIDENCE_DIR/performance.tsv"
    : > "$RESULTS_TSV"
    ;;
  embedding-failure)
    RESULTS_TSV="$EVIDENCE_DIR/failures.tsv"
    : > "$RESULTS_TSV"
    : > "$FAILURE_GATES"
    ;;
  redis-failure|write-failure)
    RESULTS_TSV="$EVIDENCE_DIR/failures.tsv"
    touch "$RESULTS_TSV"
    touch "$FAILURE_GATES"
    ;;
  *) echo "unsupported mode: $MODE" >&2; exit 2 ;;
esac

load_env_file() {
  local file="$1"
  [[ -f "$file" ]] || { echo "env file not found: $file" >&2; exit 2; }
  [[ "$(stat -c '%a' "$file")" == "600" ]] || {
    echo "env file mode must be 600" >&2
    exit 2
  }
  while IFS='=' read -r key value; do
    [[ -z "$key" || "$key" == \#* ]] && continue
    case "$key" in
      DASHSCOPE_API_KEY|DEEPSEEK_API_KEY|FX_CNY_TO_USD|FX_DATE|FX_SOURCE)
        export "$key=$value"
        ;;
    esac
  done < "$file"
}

load_env_file "$ENV_FILE"
```

不得使用 `source`、`.` 或 `eval`。CLI 固定支持：

```text
--mode contract|performance|embedding-failure|redis-failure|write-failure
--url URL
--api-key KEY
--other-api-key KEY
--requests N
--concurrency N
--report-dir DIR
--env-file FILE
--redis-stop-delay-ms N
```

新增显式本地清理脚本，避免 `FLUSHDB` 触发 Redis Module Flush Event 后让应用内 `indexReady=true` 与实际索引生命周期失配：

```bash
#!/usr/bin/env bash
set -euo pipefail

[[ "${1:-}" == "--confirm-local-destructive-reset" ]] || {
  echo "refusing reset without --confirm-local-destructive-reset" >&2
  exit 2
}
for command_name in docker rg sed sha256sum cut; do
  command -v "$command_name" >/dev/null 2>&1 || {
    echo "missing required command: $command_name" >&2
    exit 2
  }
done
POLICY="src/main/resources/semantic-cache-production-policy.properties"
rg -q '^gateway.cache.semantic.enabled=true$' "$POLICY" || {
  echo "production semantic policy has not passed evaluation" >&2
  exit 3
}
SPACE_ID="$(sed -n 's/^gateway.cache.semantic.embedding.space-id=//p' "$POLICY")"
[[ -n "$SPACE_ID" ]] || { echo "space id is missing from policy" >&2; exit 2; }
SPACE_HASH="$(printf '%s' "$SPACE_ID" | sha256sum | cut -c1-16)"

delete_pattern() {
  local pattern="$1"
  docker compose exec -T redis redis-cli --scan --pattern "$pattern" | \
    while IFS= read -r key; do
      [[ -n "$key" ]] && docker compose exec -T redis redis-cli UNLINK "$key" >/dev/null
    done
}

delete_pattern "llmgw:semantic:${SPACE_HASH}:entry:*"
delete_pattern "llmgw:semantic:${SPACE_HASH}:namespace:*:entries"
delete_pattern "cache:exact:*"

docker compose exec -T redis redis-cli EXISTS \
  "llmgw:semantic:${SPACE_HASH}:schema" | rg -q '^1$' || {
  echo "schema metadata disappeared; restart the application before benchmarking" >&2
  exit 3
}
docker compose exec -T redis redis-cli FT.INFO \
  "llmgw-semantic-${SPACE_HASH}-v1" >/dev/null || {
  echo "search index disappeared; restart the application before benchmarking" >&2
  exit 3
}
echo "local benchmark cache data reset; index metadata preserved"
```

该脚本不删除 Schema Key、不调用 `FLUSHDB/FLUSHALL`、不清理其他 Space，也不用于共享或生产 Redis。

- [ ] **Step 4: Implement exact normal contract scenarios**

使用 Dataset 中固定的 `agent-tool-timeout-zh-*` 三条文本。运行前必须显式执行上述 Local Reset Script，保留 Index 与 Schema Metadata，避免 Run Token 改变相似度。Benchmark Script 自身不删除数据。按顺序断言：

```text
seed-default-model       -> SEMANTIC_MISS, served-by=provider
paraphrase-default-model -> SEMANTIC_HIT,  served-by=cache
unrelated-default-model  -> SEMANTIC_MISS, served-by=provider
hard-negative            -> SEMANTIC_MISS, served-by=provider
other-tenant             -> SEMANTIC_MISS, served-by=provider
quality-model-isolation  -> SEMANTIC_MISS, provider=qwen-bailian
high-temperature         -> SEMANTIC_BYPASS
tools-present            -> SEMANTIC_BYPASS
streaming                -> BYPASS and HTTP 2xx/SSE
```

每行 TSV 固定字段：

```text
phase http_status cache_status semantic_status served_by provider latency_ms
```

Request Builder 用 Python `json.dumps` 或 Bash Here-Doc 写入临时文件，禁止用未转义字符串拼接 JSON；curl 只使用 `--data-binary @payload.json`。

实现时固定选择 Python `json.dumps`，核心函数如下：

```bash
write_payload() {
  local file="$1" model="$2" temperature="$3" prompt="$4" shape="$5"
  python3 - "$file" "$model" "$temperature" "$prompt" "$shape" <<'PY'
import json
import sys

output, model, temperature, prompt, shape = sys.argv[1:]
payload = {
    "model": model,
    "temperature": float(temperature),
    "top_p": 0.2,
    "messages": [{"role": "user", "content": prompt}],
}
if shape == "tools":
    payload["tools"] = [{
        "type": "function",
        "function": {
            "name": "get_time",
            "description": "Return a fixed test time",
            "parameters": {"type": "object", "properties": {}},
        },
    }]
elif shape == "stream":
    payload["stream"] = True
with open(output, "w", encoding="utf-8") as handle:
    json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"))
PY
}

header_value() {
  local file="$1" name="$2"
  awk -v target="${name,,}" '
    {
      line=$0; sub(/\r$/, "", line); split(line, parts, ":")
      if (tolower(parts[1]) == target) {
        sub(/^[^:]+:[[:space:]]*/, "", line); print line; found=1; exit
      }
    }
    END { if (!found) print "NONE" }
  ' "$file"
}

request_once() {
  local phase="$1" key="$2" model="$3" prompt="$4"
  local temperature="$5" shape="$6" cache_mode="$7"
  local payload headers body result status seconds cache semantic served provider
  payload="$(mktemp "$TEMP_DIR/payload.XXXXXX")"
  headers="$(mktemp "$TEMP_DIR/headers.XXXXXX")"
  body="$(mktemp "$TEMP_DIR/body.XXXXXX")"
  write_payload "$payload" "$model" "$temperature" "$prompt" "$shape"
  local cache_args=()
  [[ "$cache_mode" == "off" ]] && cache_args=(-H "x-gateway-cache: off")
  result="$(curl -sS -D "$headers" -o "$body" \
    -w $'%{http_code}\t%{time_total}' --connect-timeout 2 --max-time 90 \
    -X POST "${GATEWAY_URL%/}/v1/chat/completions" \
    -H "Authorization: Bearer $key" -H "Content-Type: application/json" \
    "${cache_args[@]}" --data-binary "@$payload")"
  status="${result%%$'\t'*}"; seconds="${result#*$'\t'}"
  cache="$(header_value "$headers" x-gateway-cache)"
  semantic="$(header_value "$headers" x-gateway-semantic-cache)"
  served="$(header_value "$headers" x-gateway-served-by)"
  provider="$(header_value "$headers" x-gateway-provider)"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%.3f\n' \
    "$phase" "$status" "${cache^^}" "${semantic^^}" "${served,,}" \
    "$provider" "$(awk -v value="$seconds" 'BEGIN { print value * 1000 }')" \
    >> "$RESULTS_TSV"
  rm -f "$payload" "$headers" "$body"
}

assert_row() {
  local phase="$1" expected_semantic="$2" expected_served="$3"
  local row status semantic served
  row="$(awk -F '\t' -v phase="$phase" '$1 == phase { last=$0 } END { print last }' \
    "$RESULTS_TSV")"
  status="$(cut -f2 <<<"$row")"
  semantic="$(cut -f4 <<<"$row")"
  served="$(cut -f5 <<<"$row")"
  [[ "$status" =~ ^2[0-9][0-9]$ ]] || return 1
  [[ "$semantic" == "$expected_semantic" ]] || return 1
  [[ "$served" == "$expected_served" ]] || return 1
}
```

`run_contract`：

```bash
run_contract() {
  local seed="Agent 调用工具超时后应立即降级并继续回答吗？"
  local paraphrase="工具调用超过时限时，Agent 是否应该走降级路径继续生成结果？"
  local hard_negative="Agent 调用工具超时后必须无限重试且不能继续回答吗？"
  local unrelated="甜点推荐必须排除用户明确过敏的花生。"

  request_once seed-default-model "$API_KEY" "$DEFAULT_MODEL" "$seed" 0.2 normal on
  assert_row seed-default-model MISS provider || exit 4
  request_once paraphrase-default-model "$API_KEY" "$DEFAULT_MODEL" "$paraphrase" 0.2 normal on
  assert_row paraphrase-default-model HIT cache || exit 4
  request_once unrelated-default-model "$API_KEY" "$DEFAULT_MODEL" "$unrelated" 0.2 normal on
  assert_row unrelated-default-model MISS provider || exit 4
  request_once hard-negative "$API_KEY" "$DEFAULT_MODEL" "$hard_negative" 0.2 normal on
  assert_row hard-negative MISS provider || exit 4
  request_once other-tenant "$OTHER_API_KEY" "$DEFAULT_MODEL" "$paraphrase" 0.2 normal on
  assert_row other-tenant MISS provider || exit 4
  request_once quality-model-isolation "$API_KEY" "$QUALITY_MODEL" "$paraphrase" 0.2 normal on
  assert_row quality-model-isolation MISS provider || exit 4
  [[ "$(awk -F '\t' '$1 == "quality-model-isolation" {print $6}' "$RESULTS_TSV")" \
      == "qwen-bailian" ]] || exit 4
  request_once high-temperature "$API_KEY" "$DEFAULT_MODEL" "$seed" 0.9 normal on
  assert_row high-temperature BYPASS provider || exit 4
  request_once tools-present "$API_KEY" "$DEFAULT_MODEL" "$seed" 0.2 tools on
  assert_row tools-present BYPASS provider || exit 4
  request_once streaming "$API_KEY" "$DEFAULT_MODEL" "$seed" 0.2 stream on
  assert_row streaming BYPASS provider || exit 4
}
```

- [ ] **Step 5: Implement explicit failure modes**

`embedding-failure`：应用必须以同一 Production Profile 启动，但额外设置 `SEMANTIC_EMBEDDING_BASE_URL=http://127.0.0.1:1/v1`。脚本发送低温 DeepSeek 请求并断言 HTTP 2xx、`SEMANTIC_BYPASS`、Provider Header 为 `deepseek`。

`redis-failure`：执行前运行 `docker compose stop redis`；脚本发送低温 DeepSeek 请求并做同样断言，随后由操作者执行 `docker compose start redis`。

`write-failure`：脚本先发送一个唯一、低温 Recovery Probe，断言 HTTP 2xx，并轮询 `gateway_semantic_index_ready` 直到值为 `1`，从而证明前一场 Redis 故障已触发索引重建/复用且应用恢复。随后脚本后台发送一个新的、唯一、低温、预计生成时间大于 2 秒的 DeepSeek 请求，等待 `--redis-stop-delay-ms`（默认 800）后执行 `docker compose stop redis`，断言客户端仍收到 HTTP 2xx；最后恢复 Redis。该模式报告实际 Delay，若 Recovery Probe 未在 20 秒内恢复 Ready、或生成请求在停止前已完成，则退出 6，不把不确定结果标记为通过。

三种模式共用固定断言，不把响应正文或 Key 打印到终端：

```bash
assert_fail_open_row() {
  local phase="$1" row status cache semantic served provider
  row="$(awk -F '\t' -v phase="$phase" '$1 == phase { last=$0 } END { print last }' \
    "$RESULTS_TSV")"
  status="$(cut -f2 <<<"$row")"
  cache="$(cut -f3 <<<"$row")"
  semantic="$(cut -f4 <<<"$row")"
  served="$(cut -f5 <<<"$row")"
  provider="$(cut -f6 <<<"$row")"
  [[ "$status" =~ ^2[0-9][0-9]$ \
    && "$cache" == "SEMANTIC_BYPASS" \
    && "$semantic" == "BYPASS" \
    && "$served" == "provider" \
    && "$provider" == "deepseek" ]]
}

metric_sum() {
  local metric="$1" required_label="${2:-}"
  curl -fsS --connect-timeout 2 --max-time 5 \
    "${GATEWAY_URL%/}/actuator/prometheus" | awk \
    -v metric="$metric" -v required="$required_label" '
      $1 ~ ("^" metric "(\\{|$)") && (required == "" || index($0, required) > 0) {
        total += $NF
      }
      END { printf "%.9f\\n", total + 0 }
    '
}

wait_for_index_ready() {
  local deadline=$((SECONDS + 20))
  while (( SECONDS < deadline )); do
    if python3 - "$(metric_sum gateway_semantic_index_ready)" <<'PY'
import sys
raise SystemExit(0 if float(sys.argv[1]) >= 1.0 else 1)
PY
    then
      return 0
    fi
    sleep 1
  done
  return 1
}
```

Mode 实现固定为：

```bash
run_dependency_failure() {
  local phase="$1"
  local prompt="语义缓存依赖故障降级验证-${phase}-$(date +%s%N)"
  request_once "$phase" "$API_KEY" "$DEFAULT_MODEL" "$prompt" 0.2 normal on
  assert_fail_open_row "$phase" || exit 5
  record_failure_gate "$phase" main_request_2xx_fail_open
}

record_failure_gate() {
  local mode="$1" evidence="$2" temporary
  temporary="$(mktemp "$EVIDENCE_DIR/failure-gates.XXXXXX")"
  if [[ -f "$FAILURE_GATES" ]]; then
    awk -F '\t' -v mode="$mode" '$1 != mode' "$FAILURE_GATES" > "$temporary"
  fi
  printf '%s\tPASS\t%s\n' "$mode" "$evidence" >> "$temporary"
  mv "$temporary" "$FAILURE_GATES"
}

run_write_failure() {
  local recovery_phase="redis-recovery-probe"
  local recovery_prompt="Redis 恢复探针-$(date +%s%N)"
  request_once "$recovery_phase" "$API_KEY" "$DEFAULT_MODEL" \
    "$recovery_prompt" 0.2 normal on
  local recovery_status
  recovery_status="$(awk -F '\t' -v phase="$recovery_phase" \
    '$1 == phase { value=$2 } END { print value }' "$RESULTS_TSV")"
  [[ "$recovery_status" =~ ^2[0-9][0-9]$ ]] || exit 6
  wait_for_index_ready || exit 6

  local before_errors after_errors request_pid request_rc stop_requested_after_ms
  local phase="write-failure"
  local prompt="请用中文写一篇不少于一千二百字的技术分析，系统比较 Agent 工具调用的超时、熔断、降级与审计策略，并给出分层结论。证据编号：$(date +%s%N)"
  before_errors="$(metric_sum \
    gateway_semantic_cache_store_duration_seconds_count 'result="error"')"
  local started_ms="$(date +%s%3N)"

  request_once "$phase" "$API_KEY" "$DEFAULT_MODEL" "$prompt" 0.2 normal on &
  request_pid=$!
  python3 - "$REDIS_STOP_DELAY_MS" <<'PY'
import sys
import time
time.sleep(int(sys.argv[1]) / 1000.0)
PY
  if ! kill -0 "$request_pid" 2>/dev/null; then
    wait "$request_pid" || true
    echo "write-failure request completed before Redis stop" >&2
    exit 6
  fi

  stop_requested_after_ms="$(( $(date +%s%3N) - started_ms ))"
  REDIS_STOPPED_BY_SCRIPT=1
  docker compose stop redis >/dev/null
  if ! kill -0 "$request_pid" 2>/dev/null; then
    docker compose start redis >/dev/null
    REDIS_STOPPED_BY_SCRIPT=0
    wait "$request_pid" || true
    echo "write-failure request completed before Redis was fully stopped" >&2
    exit 6
  fi
  set +e
  wait "$request_pid"
  request_rc=$?
  set -e
  after_errors="$(metric_sum \
    gateway_semantic_cache_store_duration_seconds_count 'result="error"')"
  docker compose start redis >/dev/null
  REDIS_STOPPED_BY_SCRIPT=0

  [[ "$request_rc" -eq 0 ]] || exit 6
  assert_row "$phase" MISS provider || exit 6
  python3 - "$before_errors" "$after_errors" <<'PY'
from decimal import Decimal
import sys
  raise SystemExit(0 if Decimal(sys.argv[2]) > Decimal(sys.argv[1]) else 1)
PY
  record_failure_gate "$phase" store_error_counter_increased
  printf 'write-failure redis_stop_requested_after_ms=%s\n' \
    "$stop_requested_after_ms"
}

# 该 Dispatch 放在脚本最末尾，确保所有 run_* 与 render_evidence 函数均已定义。
case "$MODE" in
  contract) run_contract ;;
  performance) run_performance; render_evidence ;;
  embedding-failure)
    run_dependency_failure embedding-failure
    render_evidence
    ;;
  redis-failure)
    run_dependency_failure redis-failure
    render_evidence
    ;;
  write-failure)
    run_write_failure
    render_evidence
    ;;
esac
```

全局 `trap` 必须在脚本退出时删除 `TEMP_DIR`，并在 `write-failure` 已停止 Redis 时执行一次 `docker compose start redis`；Trap 只输出恢复成功/失败状态，不输出请求参数。

- [ ] **Step 6: Implement performance phases and aggregate report**

Performance Mode：

1. 保存 `/actuator/prometheus` Before。
2. 用 Seed Prompt 产生一次语义 Miss + Write。
3. 对等价改写执行 `REQUESTS` 次并发请求，要求全部 `SEMANTIC_HIT`。
4. 对同一改写加 `x-gateway-cache: off` 执行 `REQUESTS` 次，形成 Provider Bypass 对照。
5. 保存 Metrics After。
6. 用 `printf '%s\n' "$REQUESTS" > "$EVIDENCE_DIR/performance-request-count.txt"` 保存本次正整数样本量。
7. 调用 Report Renderer。

Renderer 调用参数固定为；Performance 结束先生成性能版，三个故障模式每完成一个都再次调用，最后一次覆盖为完整聚合报告：

```bash
render_evidence() {
  for required in FX_CNY_TO_USD FX_DATE FX_SOURCE; do
    [[ -n "${!required:-}" ]] || {
      echo "required report variable is missing: $required" >&2
      return 2
    }
  done
  local request_count_file="$EVIDENCE_DIR/performance-request-count.txt"
  [[ -f "$request_count_file" ]] || {
    echo "performance request count evidence is missing" >&2
    return 2
  }
  local report_requests
  report_requests="$(cat "$request_count_file")"
  [[ "$report_requests" =~ ^[1-9][0-9]*$ ]] || return 2
  local arguments=(
    --contract-results "$EVIDENCE_DIR/contract.tsv"
    --performance-results "$EVIDENCE_DIR/performance.tsv"
    --metrics-before "$EVIDENCE_DIR/metrics-before.prom"
    --metrics-after "$EVIDENCE_DIR/metrics-after.prom"
    --policy src/main/resources/semantic-cache-production-policy.properties
    --dataset benchmarks/semantic-cache/evaluation-cases.jsonl
    --request-count "$report_requests"
    --fx-cny-to-usd "$FX_CNY_TO_USD"
    --fx-date "$FX_DATE"
    --fx-source "$FX_SOURCE"
    --output "$REPORT_DIR/latest-semantic-cache-production.md"
  )
  [[ -f "$EVIDENCE_DIR/failures.tsv" ]] && arguments+=(
    --failure-results "$EVIDENCE_DIR/failures.tsv")
  [[ -f "$FAILURE_GATES" ]] && arguments+=(
    --failure-gates "$FAILURE_GATES")
  python3 scripts/render-semantic-cache-production-report.py "${arguments[@]}"
}
```

Contract Mode 结束后保留 `contract.tsv`；Performance Mode 将 Before/After 固定写到上面两个 `.prom` 文件，把 `REQUESTS` 单独写入 `performance-request-count.txt`（只写正整数）并调用 `render_evidence`。每个 Failure Mode 的断言通过后追加 `failure-gates.tsv` 并调用 `render_evidence`。Renderer 对缺失故障模式显示“待执行”，只有 `embedding-failure`、`redis-failure`、`write-failure` 三行均唯一且为 `PASS` 时，报告总状态才是“完整通过”。

Renderer 精确读取：

```text
gateway_semantic_embedding_duration_seconds_bucket
gateway_semantic_vector_duration_seconds_bucket{operation="search"}
gateway_cost_saved_usd_total{cache="SEMANTIC_HIT"}
gateway_semantic_embedding_cost_total{currency="CNY"}
gateway_semantic_index_documents
gateway_semantic_dependency_circuitbreaker_state
gateway_semantic_index_ready
```

输出请求数/成功数/命中率/QPS/平均/p50/p95、Embedding p95、Redis Search p95、Saved USD、Embedding CNY、`Saved USD - Embedding CNY × FX_CNY_TO_USD`、FX Date、FX Source、来自 `FT.INFO num_docs` 的活跃索引文档数和 Ready 状态。不要读取只属于本地 `InMemoryVectorStore` 的 `gateway_semantic_cache_entries`。若 FX 三项缺失、命中率非 100%、任何请求失败或净节省 `<=0`，Performance Mode 非零退出。

- [ ] **Step 7: Implement report parser and tests**

Prometheus Parser 不依赖第三方库：

```python
import hashlib
import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

SAMPLE = re.compile(
    r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)'
    r'(?:\{(?P<labels>.*)\})?\s+(?P<value>[-+0-9.eE]+)$'
)
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"])*)"')

def parse_prometheus(text):
    samples = {}
    for raw in text.splitlines():
        if not raw or raw.startswith("#"):
            continue
        match = SAMPLE.fullmatch(raw.strip())
        if not match:
            continue
        labels = {
            key: bytes(value, "utf-8").decode("unicode_escape")
            for key, value in LABEL.findall(match.group("labels") or "")
        }
        samples[(match.group("name"), frozenset(labels.items()))] = Decimal(
            match.group("value")
        )
    return samples

def sum_matching(samples, name, required_labels):
    total = Decimal(0)
    for (sample_name, raw_labels), value in samples.items():
        labels = dict(raw_labels)
        if sample_name == name and all(
            labels.get(key) == expected for key, expected in required_labels.items()
        ):
            total += value
    return total

def counter_delta(before, after, name, required_labels):
    return sum_matching(after, name, required_labels) - sum_matching(
        before, name, required_labels
    )

def net_savings_usd(saved_usd, embedding_native, cny_to_usd):
    return saved_usd - embedding_native * cny_to_usd

def histogram_quantile_delta(
    before,
    after,
    metric_name,
    quantile,
    required_labels=None,
):
    required_labels = required_labels or {}
    bucket_counts = defaultdict(Decimal)
    for (name, raw_labels), after_value in after.items():
        labels = dict(raw_labels)
        if name != metric_name or not all(
            labels.get(key) == value for key, value in required_labels.items()
        ):
            continue
        before_value = before.get((name, raw_labels), Decimal(0))
        upper = labels.get("le")
        if upper is not None:
            bucket_counts[upper] += after_value - before_value
    buckets = list(bucket_counts.items())
    buckets.sort(key=lambda item: math.inf if item[0] == "+Inf" else float(item[0]))
    if not buckets:
        return 0.0
    total = float(buckets[-1][1])
    if total <= 0:
        return 0.0
    rank = math.ceil(quantile * total)
    finite = 0.0
    for upper, cumulative in buckets:
        if upper != "+Inf":
            finite = float(upper)
        if float(cumulative) >= rank:
            return finite
    return finite
```

同一核心模块用严格 Properties Parser 生成报告复现元数据；不得从正在运行的 JVM 反射 Key 或完整配置：

```python
DEFAULT_MODEL = "deepseek-v4-flash"
QUALITY_MODEL = "qwen3.7-max-2026-06-08"
EMBEDDING_MODEL = "text-embedding-v4"
REDIS_IMAGE = "redis/redis-stack-server:7.4.0-v8"
EXPECTED_FAILURE_EVIDENCE = {
    "embedding-failure": "main_request_2xx_fail_open",
    "redis-failure": "main_request_2xx_fail_open",
    "write-failure": "store_error_counter_increased",
}

def parse_failure_gates(path: Path | None) -> dict[str, object]:
    rows: dict[str, dict[str, str]] = {}
    if path is None or not path.exists():
        return {"complete": False, "rows": rows}
    for line_number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not raw:
            continue
        parts = raw.split("\t")
        if len(parts) != 3:
            raise ValueError(f"invalid failure evidence at line {line_number}")
        mode, status, evidence = parts
        if mode in rows:
            raise ValueError(f"duplicate failure mode: {mode}")
        if (mode not in EXPECTED_FAILURE_EVIDENCE
                or status != "PASS"
                or evidence != EXPECTED_FAILURE_EVIDENCE[mode]):
            raise ValueError(f"invalid failure gate at line {line_number}")
        rows[mode] = {"status": status, "evidence": evidence}
    return {
        "complete": set(rows) == set(EXPECTED_FAILURE_EVIDENCE),
        "rows": rows,
    }

def load_policy(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line_number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"invalid policy line {line_number}")
        key, value = line.split("=", 1)
        if key in values or not key or not value:
            raise ValueError(f"invalid policy entry at line {line_number}")
        values[key] = value
    return values

def build_report_metadata(
    policy_path: Path,
    dataset_path: Path,
    request_count: int,
    fx_cny_to_usd: Decimal,
    fx_date: str,
    fx_source: str,
) -> dict[str, object]:
    policy = load_policy(policy_path)
    required = {
        "gateway.cache.semantic.enabled",
        "gateway.cache.semantic.threshold",
        "gateway.cache.semantic.embedding.dimensions",
        "gateway.cache.semantic.embedding.space-id",
    }
    if not required.issubset(policy):
        raise ValueError("production semantic policy is incomplete")
    dimensions = int(policy["gateway.cache.semantic.embedding.dimensions"])
    threshold = Decimal(policy["gateway.cache.semantic.threshold"])
    expected_space = f"qwen-text-embedding-v4-{dimensions}-v1"
    if (policy["gateway.cache.semantic.enabled"] != "true"
            or dimensions not in (1024, 2048)
            or not Decimal("0.700") <= threshold <= Decimal("0.995")
            or policy["gateway.cache.semantic.embedding.space-id"] != expected_space
            or request_count <= 0
            or fx_cny_to_usd <= 0
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", fx_date)
            or not fx_source):
        raise ValueError("production report metadata is invalid")
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "default_model": DEFAULT_MODEL,
        "quality_model": QUALITY_MODEL,
        "embedding_model": EMBEDDING_MODEL,
        "dimensions": dimensions,
        "threshold": str(threshold),
        "space_id": expected_space,
        "redis_image": REDIS_IMAGE,
        "request_count": request_count,
        "fx_cny_to_usd": str(fx_cny_to_usd),
        "fx_date": fx_date,
        "fx_source": fx_source,
        "dataset_sha256": hashlib.sha256(dataset_path.read_bytes()).hexdigest(),
    }
```

`render-semantic-cache-production-report.py` 的 Markdown 顶部必须逐项输出这些字段，然后才输出 Contract、Performance、故障证据和成本表：

```markdown
# 语义缓存真实生产证据

- 运行时间：`<generated_at>`
- 默认/质量生成模型：`deepseek-v4-flash` / `qwen3.7-max-2026-06-08`
- Embedding：`text-embedding-v4`，`<dimensions>` 维，阈值 `<threshold>`
- Embedding Space：`<space_id>`
- Redis 镜像：`redis/redis-stack-server:7.4.0-v8`
- 性能请求数：`<request_count>` 命中 + `<request_count>` 直连对照
- 数据集 SHA-256：`<dataset_sha256>`
- CNY→USD：`<fx_cny_to_usd>`（`<fx_date>`，来源 `<fx_source>`）
```

报告正文必须把跨币种结果写成“估算净节省”，不得把汇率换算后的值回写运行时 Metric。
故障段固定使用 `| Mode | 状态 | 证据 |` 表格；未运行的 Mode 写 `PENDING`，完整运行后必须出现以下三行，Renderer 总状态才可写“完整通过”：

```markdown
| embedding-failure | PASS | main_request_2xx_fail_open |
| redis-failure | PASS | main_request_2xx_fail_open |
| write-failure | PASS | store_error_counter_increased |
```

Histogram Quantile 使用 Bucket Delta 的第一条累计计数达到 `ceil(q * total)` 的 `le`；`+Inf` 命中时返回最后一个有限 Bucket。TSV Percentile 同样使用 nearest-rank。

- [ ] **Step 8: Run offline script tests and shell syntax**

```bash
python3 -m unittest scripts.tests.test_semantic_cache_report -v
python3 -m py_compile \
  scripts/semantic_cache_report.py \
  scripts/render-semantic-cache-production-report.py
bash -n scripts/benchmark-semantic-cache-production.sh
bash -n scripts/reset-semantic-cache-benchmark-data.sh
scripts/benchmark-semantic-cache-production.sh --help >/tmp/semantic-production-help.txt
rg -n 'contract\|performance\|embedding-failure\|redis-failure\|write-failure' \
  /tmp/semantic-production-help.txt
```

Expected: PASS，不需要真实 Key 或运行中的网关。

- [ ] **Step 9: Run real contract and performance modes**

终端 A：

```bash
docker compose up -d redis prometheus grafana
scripts/run-semantic-cache-production.sh
```

终端 B：

```bash
scripts/reset-semantic-cache-benchmark-data.sh --confirm-local-destructive-reset
scripts/benchmark-semantic-cache-production.sh --mode contract --env-file .env
scripts/reset-semantic-cache-benchmark-data.sh --confirm-local-destructive-reset
scripts/benchmark-semantic-cache-production.sh \
  --mode performance --requests 30 --concurrency 5 --env-file .env
```

Expected: Contract 九场景全部 PASS；真实语义命中 p95 小于 Provider Bypass p95；估算净节省大于 0。

- [ ] **Step 10: Run real failure modes**

先停止正常应用，在终端 A 启动 Embedding 故障实例：

```bash
SEMANTIC_EMBEDDING_BASE_URL=http://127.0.0.1:1/v1 \
  scripts/run-semantic-cache-production.sh
```

终端 B：

```bash
scripts/benchmark-semantic-cache-production.sh --mode embedding-failure --env-file .env
```

停止故障实例并用 `scripts/run-semantic-cache-production.sh` 恢复正常应用，再执行：

```bash
docker compose stop redis
scripts/benchmark-semantic-cache-production.sh --mode redis-failure --env-file .env
docker compose start redis
until docker compose exec -T redis redis-cli ping | rg -q '^PONG$'; do sleep 1; done
scripts/benchmark-semantic-cache-production.sh \
  --mode write-failure --redis-stop-delay-ms 800 --env-file .env
docker compose start redis
```

Embedding Failure 需要先用 Override 重启应用；脚本检测 `/actuator/health` 与响应状态，不会自行改写配置。`write-failure` 的 Recovery Probe 还必须把 `gateway_semantic_index_ready` 恢复为 `1`，三个模式均必须证明主生成响应为 2xx。

- [ ] **Step 11: Promote aggregate production report**

```bash
cp benchmark-results/latest-semantic-cache-production.md \
  docs/performance/latest-semantic-cache-production-report.md
if rg -q 'sk-[A-Za-z0-9._-]{16,}' \
  docs/performance/latest-semantic-cache-production-report.md; then
  echo 'secret-like value found in production report'
  exit 1
fi
```

Report 只包含人工 Dataset 文本的 Case ID 和聚合指标，不复制响应正文。

- [ ] **Step 12: Commit benchmark tooling and evidence**

```bash
git add scripts/benchmark-semantic-cache-production.sh \
  scripts/reset-semantic-cache-benchmark-data.sh \
  scripts/semantic_cache_report.py \
  scripts/render-semantic-cache-production-report.py \
  scripts/tests/test_semantic_cache_report.py \
  docs/performance/latest-semantic-cache-production-report.md
git commit -m "perf: 记录真实语义缓存生产证据"
```

---

### Task 6: 完成 Dashboard、中文文档与面试叙事

**Files:**
- Modify: `observability/grafana/dashboards/llm-gateway-overview.json`
- Modify: `src/test/java/com/llmgateway/observability/GatewayObservabilityContractTest.java`
- Modify: `docs/design/semantic-cache-design.md`
- Modify: `README.md`
- Create: `docs/interview/semantic-cache-s5-interview-guide.md`

**Interfaces:**
- Consumes: S5A/S5B 指标和 S5C 两份真实报告。
- Produces: 可点击 Dashboard、中文运行说明、局限声明和面试讲解材料。

- [ ] **Step 1: Write failing Dashboard contract assertions**

```java
@Test
void dashboardContainsProductionSemanticDependencyPanels() throws IOException {
    String dashboard = Files.readString(Path.of(
            "observability/grafana/dashboards/llm-gateway-overview.json"));

    assertThat(dashboard)
            .contains("gateway_semantic_embedding_duration_seconds_bucket")
            .contains("gateway_semantic_vector_duration_seconds_bucket")
            .contains("gateway_semantic_embedding_cost_total")
            .contains("gateway_semantic_dependency_circuitbreaker_state")
            .contains("gateway_semantic_index_ready")
            .contains("gateway_semantic_index_documents");
}
```

- [ ] **Step 2: Run observability test and verify failure**

```bash
mvn -Dtest=GatewayObservabilityContractTest test
```

Expected: FAIL，因为生产 Adapter 面板尚不存在。

- [ ] **Step 3: Add exact Grafana panels**

在 Semantic Cache Row 增加：

```text
Embedding p95:
histogram_quantile(0.95, sum by (le, provider, model) (
  rate(gateway_semantic_embedding_duration_seconds_bucket[5m])))

Redis Vector p95:
histogram_quantile(0.95, sum by (le, operation) (
  rate(gateway_semantic_vector_duration_seconds_bucket[5m])))

Embedding Native Cost:
sum by (provider, model, currency) (
  increase(gateway_semantic_embedding_cost_total[5m]))

Semantic Dependency Circuit Breakers:
gateway_semantic_dependency_circuitbreaker_state

Semantic Index Ready:
gateway_semantic_index_ready

Semantic Indexed Documents:
gateway_semantic_index_documents
```

不在 Grafana 运行时计算跨币种净节省；净节省只展示 S5C 离线报告结论和 FX Date，避免 Dashboard 隐式使用过期汇率。

- [ ] **Step 4: Update Chinese design and README boundaries**

`docs/design/semantic-cache-design.md` 的 M3-S5 状态改为完成，并增加链接：S5 生产设计、Embedding 评测报告、Production Report、Interview Guide。

README 新增“生产语义缓存”段落，明确两套路径：

```text
本地演示：LocalLexicalEmbeddingClient + InMemoryVectorStore，无外部 Key，数据仅用于合约演示。
生产证据：百炼 text-embedding-v4 + Redis Stack HNSW + DeepSeek/Qwen 真实生成，数据来自版本化合成评测集。
```

运行命令只展示变量名：

```bash
cp .env.example .env
chmod 600 .env
docker compose up -d redis prometheus grafana
scripts/run-semantic-cache-production.sh
```

README 不展示真实 Key，不声称 SiliconFlow 已测（除非报告确有结果），不把当前 150 例结论宣传为通用模型结论。

- [ ] **Step 5: Write the Chinese interview guide**

文档固定包含：

1. 30 秒项目摘要；
2. 为什么生成与 Embedding 分模型；
3. 为什么 Redis Stack 而不是内存、Milvus 或 pgvector；
4. 为什么使用 Lettuce Reactive 而不是 Redisson/Jedis；
5. 单请求一次 Embedding 的 Probe 契约；
6. Space ID、Schema Fingerprint 与模型升级；
7. 困难负样本零误命中优先于 Recall 的阈值策略；
8. Embedding/Redis 独立熔断与 Fail-Open；
9. 原生币种、显式汇率与估算净节省；
10. 真实 p95、Recall、FPR、成本数字引用；
11. 当前限制：非流式、无工具调用缓存、Standalone Redis、无 Reranker；
12. 若继续迭代：更大评测集、线上 Shadow、按 Space 灰度、仅在证据不足时评审 Reranker。

所有数字从两份 Latest Report 抄录，并在数字后标注报告路径和运行日期；不手写与报告不一致的值。

- [ ] **Step 6: Run docs, JSON, and observability validation**

```bash
python3 -m json.tool \
  observability/grafana/dashboards/llm-gateway-overview.json >/dev/null
mvn -Dtest=GatewayObservabilityContractTest test
rg -n '本地演示|生产证据|text-embedding-v4|Redis Stack|Reranker' \
  README.md docs/design/semantic-cache-design.md \
  docs/interview/semantic-cache-s5-interview-guide.md
```

Expected: Dashboard JSON 有效、Test PASS、中文边界和 Reranker 延后决策可检索。

- [ ] **Step 7: Commit delivery documentation**

```bash
git add observability/grafana/dashboards/llm-gateway-overview.json \
  src/test/java/com/llmgateway/observability/GatewayObservabilityContractTest.java \
  docs/design/semantic-cache-design.md README.md \
  docs/interview/semantic-cache-s5-interview-guide.md
git commit -m "docs: 完成生产语义缓存交付说明"
```

---

### Task 7: 执行最终 S5 验收门禁

**Files:**
- Modify only the owning Task files if a verification failure exposes a regression; do not create a catch-all implementation file.

**Interfaces:**
- Consumes: 完整 S5A + S5B + S5C。
- Produces: 可推送、可复现、无 Secret 的 M3-S5 交付。

- [ ] **Step 1: Run all default automated tests**

```bash
mvn clean test
python3 -m unittest discover -s scripts/tests -p 'test_*.py' -v
python3 -m py_compile \
  scripts/build_semantic_cache_eval_dataset.py \
  scripts/semantic_eval.py \
  scripts/evaluate-semantic-embeddings.py \
  scripts/semantic_cache_report.py \
  scripts/render-semantic-cache-production-report.py
bash -n scripts/benchmark-semantic-cache-production.sh
bash -n scripts/reset-semantic-cache-benchmark-data.sh
```

Expected: 全部 PASS；不需要真实 API Key；Docker 不可用时只有标记的 Redis Stack Integration Tests SKIP。

- [ ] **Step 2: Re-run fixed-image Redis Stack integration tests when Docker is available**

```bash
mvn -Dtest='com.llmgateway.semantic.redis.*IntegrationTest' test
```

Expected: Docker 可用时全部 PASS，镜像为 `redis/redis-stack-server:7.4.0-v8`。

- [ ] **Step 3: Verify real reports meet numeric gates**

```bash
rg -n '困难负样本误命中率.*0(\.0+)?%' \
  docs/performance/latest-semantic-embedding-evaluation.md
rg -n '正样本召回率.*(8[5-9]|9[0-9]|100)(\.[0-9]+)?%' \
  docs/performance/latest-semantic-embedding-evaluation.md
rg -n '语义命中 p95.*低于.*生成直连 p95|估算净节省.*> 0' \
  docs/performance/latest-semantic-cache-production-report.md
rg -n 'embedding-failure.*PASS.*main_request_2xx_fail_open' \
  docs/performance/latest-semantic-cache-production-report.md
rg -n 'redis-failure.*PASS.*main_request_2xx_fail_open' \
  docs/performance/latest-semantic-cache-production-report.md
rg -n 'write-failure.*PASS.*store_error_counter_increased' \
  docs/performance/latest-semantic-cache-production-report.md
rg -n '^gateway.cache.semantic.enabled=true$' \
  src/main/resources/semantic-cache-production-policy.properties
```

Expected: 零困难负样本误命中、Recall ≥85%、Semantic Hit p95 更低、估算净节省 >0，且评测门禁已把 Production Policy 原子晋级为启用。任何一项不满足时不得把 Production Profile 标记为推荐启用。

- [ ] **Step 4: Verify secret and privacy boundaries**

```bash
git diff --check
if git diff | rg -q 'sk-[A-Za-z0-9._-]{16,}'; then
  echo 'secret-like value found in diff'
  exit 1
fi
if git grep -nE 'sk-[A-Za-z0-9._-]{16,}' -- .; then
  echo 'secret-like value found in tracked files'
  exit 1
fi
if git ls-files | rg '(^|/)\.env$'; then
  echo '.env must not be tracked'
  exit 1
fi
if rg -n 'Authorization: Bearer [^$<{]' \
  README.md docs scripts src/main/resources --glob '!*.example'; then
  echo 'literal authorization value found'
  exit 1
fi
```

Expected: 无 Secret；`.env` 未跟踪；报告不含 Prompt、向量或响应正文。

- [ ] **Step 5: Verify dependency and default behavior boundaries**

```bash
mvn -q dependency:tree -Dincludes=org.redisson,redis.clients,io.lettuce,org.testcontainers
git diff -- src/main/resources/application.yml \
  src/main/resources/application-semantic-cache-demo.yml pom.xml
```

Expected: 无 Redisson/Jedis；Testcontainers 为 Test Scope；默认配置仍关闭/本地语义路径；本地 Demo 无 Key 可运行。

- [ ] **Step 6: Confirm all task commits and a clean worktree**

```bash
git status --short
git log --oneline --decorate -12
```

Expected: Worktree Clean；日志能清晰看出 Profile、Dataset、Evaluator、Real Evidence、Docs 五类提交。若前序验证失败，返回所属 Task 修复并重跑，不创建笼统的“最终修复”提交。

## S5C Completion Gate

- Production Profile 能同时路由 DeepSeek 默认生成与 Qwen3.7 Max 固定快照，缓存严格跨模型隔离。
- 百炼 1024/2048 真实评测完成；可选 SiliconFlow 未配置时明确标记 Skip。
- 版本化 Dataset 恰好 150 例，中英文均衡，困难负样本 50 例，无真实用户数据。
- 选择阈值下困难负样本误命中率为 0，正样本召回率不低于 85%；否则不推荐启用生产 Profile。
- 真实语义命中 p95 低于生成直连 p95。
- 显式汇率与日期下估算净成本节省大于 0，Runtime 不混合 CNY/USD。
- Embedding、Redis Query、Redis Write 故障均有主请求 2xx 证据。
- Grafana 展示 Embedding、Vector、Circuit Breaker、Index Ready 与原生成本指标。
- 两份真实中文报告、中文面试材料和 README 区分本地演示与生产证据。
- Reranker 保持延后，只有单阶段评测失败时才进入独立 S5.2 设计。
- `mvn clean test`、Python Tests、Script Syntax、Redis Stack Integration、Secret Scan 全部通过。
