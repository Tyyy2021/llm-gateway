# 语义缓存 S5 生产适配器设计

日期：2026-07-11

状态：设计已确认，S5A/S5B/S5C 实施计划已完成

里程碑：M3-S5 生产级 Embedding 与向量存储适配器

## 1. 背景

M3-S1 至 M3-S4 已完成语义缓存核心链路、本地确定性实现、成本语义、可观测指标、演示脚本和性能证据。目前实现能够证明以下能力：

- 精确缓存未命中后执行语义缓存查询；
- 按租户与生成模型隔离缓存命名空间；
- 使用本地词法向量和内存向量存储完成确定性测试；
- 对流式请求、工具调用、高随机性请求等高风险场景保守绕过；
- 对查询与写回错误执行 fail-open；
- 记录命中、相似度、延迟、条目数与成本节省。

现阶段的主要限制是本地词法 Embedding 和内存向量存储不具备生产代表性。S5 将在不破坏既有接口边界和本地演示能力的前提下，引入真实 Embedding API 与 Redis Stack 向量检索，并建立可重复的真实模型评测与端到端证据。

## 2. 设计目标

1. 接入生产可用的 OpenAI-Compatible Embedding API。
2. 使用 Redis Stack HNSW 索引实现持久化、可过期、可隔离的向量检索。
3. 保持 DeepSeek 生成模型与 Qwen Embedding 模型解耦。
4. 支持 DeepSeek 默认生成和 Qwen 高质量生成路由，同时禁止跨生成模型复用缓存。
5. 单请求最多调用一次 Embedding API，并在未命中写回时复用查询向量。
6. 对真实 Embedding 成本、延迟、错误和熔断状态提供独立观测。
7. 在 Embedding 或 Redis Stack 故障时保证主生成请求继续执行。
8. 通过真实 API、困难负样本和端到端压测校准阈值，而不是仅依赖公开榜单。
9. 保留无外部 Key 的本地实现，使单元测试和基础演示仍可离线运行。
10. 形成可在面试中说明的模型选型、数据边界、容错和性能证据。

## 3. 非目标

S5 首版不处理以下事项：

- 不将语义缓存扩展到流式响应；
- 不缓存工具调用、`tool_choice`、`n > 1` 或高随机性请求；
- 不开放跨租户缓存共享；
- 不引入 Milvus、pgvector、Elasticsearch 或第二套生产向量数据库；
- 不实现多模态 Embedding；
- 不在首版验收 Redis Cluster、Sentinel 或托管 Redis 的部署差异；
- 不在运行时自动迁移不同 Embedding 空间中的历史向量；
- 不在首版加入 Reranker；
- 不把原始或规范化提示词持久化到 Redis；
- 不将真实 API 测试放入默认 CI 流程；
- 不把生产默认配置改成自动开启语义缓存。

## 4. 已确认的技术决策

### 4.1 模型与供应商分工

- 默认生成模型：DeepSeek V4 Flash；
- 高质量生成模型：固定快照 `qwen3.7-max-2026-06-08`；
- 默认 Embedding：阿里云百炼 `text-embedding-v4`；
- 候选 Embedding：SiliconFlow `Qwen/Qwen3-Embedding-8B`；
- 生产向量存储：Redis Stack；
- 本地测试适配器：`LocalLexicalEmbeddingClient` 与 `InMemoryVectorStore`。

生成模型和 Embedding 模型承担不同职责，不要求来自同一模型家族。Embedding 只负责将规范化请求映射到语义空间，生成结果仍由逻辑生成模型命名空间隔离。

### 4.2 选型方法

实现不写死百炼或 SiliconFlow，而是提供通用的 OpenAI-Compatible Embedding 客户端。百炼作为首个真实生产 Profile，SiliconFlow 作为真实对照组。最终默认维度与相似度阈值由项目自己的评测集决定。

### 4.3 数据最小化

Redis 只保存：

- 命名空间哈希；
- 提示词哈希；
- Renderer 版本；
- Embedding 空间标识；
- 向量；
- 缓存响应；
- 创建时间和 Redis TTL。

Redis 不保存原始提示词或规范化提示词。日志、指标和报告同样不得包含提示词、向量、API Key 或缓存响应正文。

### 4.4 首版不加入 Reranker

Reranker 可以提升困难样本的二阶段判断能力，但必须读取并向外部服务发送候选提示词。当前缓存条目只保存哈希与向量，引入 Reranker 会扩大敏感数据持久化和传输边界。S5 首版通过高质量 Embedding、困难负样本评测和保守阈值控制误命中风险。

## 5. 总体架构

```mermaid
flowchart LR
    A[客户端请求] --> B[精确缓存]
    B -->|命中| R[返回缓存响应]
    B -->|未命中| C[规范化 Prompt]
    C --> D[OpenAI-Compatible Embedding]
    D --> E[Redis Stack KNN]
    E -->|超过阈值| R
    E -->|未命中| F[生成模型路由]
    D -. 查询向量复用 .-> G[语义缓存写回]
    F -->|DeepSeek 默认| H[DeepSeek V4 Flash]
    F -->|高质量路由| I[Qwen3.7 Max 固定快照]
    H --> G
    I --> G
    G --> J[Redis Hash + HNSW 索引]
    H --> K[返回生成响应]
    I --> K
    D -->|故障| F
    E -->|故障| F
    G -->|故障不影响响应| K
```

### 5.1 请求顺序

1. 精确缓存先执行。
2. 只有精确缓存未命中且请求满足语义缓存资格条件时才调用 Embedding。
3. Redis Stack 在同一次查询中完成命名空间过滤与 KNN 检索。
4. 最佳候选超过阈值时直接返回语义缓存响应。
5. 未命中时进入现有生成模型路由。
6. 生成成功后复用本请求已计算的向量写回 Redis。
7. 查询或写回错误不改变生成响应的 HTTP 结果。

### 5.2 组件边界

`SemanticCacheStage` 继续只负责编排和上下文状态，不感知 HTTP Embedding 协议、Redis Search 命令或供应商名称。

`EmbeddingClient` 负责从文本生成向量和返回 Usage。

`VectorStore` 负责按命名空间检索和写入 `SemanticCacheEntry`。

`DefaultSemanticCache` 负责请求规范化、资格判断、Embedding 调用、相似度阈值和请求内 Probe 复用。

`RedisStackVectorStore` 负责 Redis 数据模型、索引初始化、KNN 查询、TTL 和容量约束。

## 6. Embedding 适配器设计

### 6.1 接口返回值

现有接口：

```java
Mono<float[]> embed(String model, String input);
```

调整为：

```java
Mono<EmbeddingResult> embed(String model, String input);
```

`EmbeddingResult` 至少包含：

```java
public record EmbeddingResult(
        float[] vector,
        String provider,
        String model,
        int dimensions,
        Long promptTokens) {
}
```

`promptTokens` 对不返回 Usage 的本地适配器允许为空。向量数组在构造后不得由调用方修改；实现应在边界处执行防御性复制。

### 6.2 `OpenAiCompatibleEmbeddingClient`

职责：

- 使用现有 `WebClient.Builder` 构建按配置缓存的客户端；
- 将去除尾部斜杠的 Base URL 与 `/embeddings` 明确拼接成完整 Endpoint，避免 URI Resolver 丢失 Base URL 中的 `/v1` 路径；
- 发送 `model`、`input`、`dimensions` 和 `encoding_format=float`；
- 使用 Bearer Token 鉴权；
- 解析标准 `data[].embedding` 和 Usage；
- 将 HTTP 与协议错误映射为稳定的内部错误分类；
- 执行超时、熔断和指标记录；
- 不记录请求正文、响应向量或 Authorization Header。

首版只发送 OpenAI-Compatible 公共字段，不发送供应商专有 `instruct`、`text_type` 或任意 `extra_body`。未来改变输入指令或协议行为时必须提升 `space-id`。

### 6.3 响应校验

客户端只有在同时满足以下条件时才返回成功：

- `data` 只包含目标输入对应的一个结果；
- 结果索引为 `0`；
- 向量非空；
- 实际维度等于配置维度；
- 每个元素均不是 `NaN` 或无穷值；
- 向量范数大于零；
- 响应模型字段存在时必须非空，但不要求与请求别名逐字符一致；显式 `space-id` 和实际维度是向量空间的权威边界。

Usage 优先读取 `prompt_tokens`。当供应商的 Embedding 响应只返回 `total_tokens` 时，可将其作为实际输入 Token；两者均不存在时保持为空，不使用本地估算值冒充实际 Usage。

不符合条件时抛出协议错误，并由语义缓存层 fail-open。

### 6.4 错误分类

Embedding 错误分为：

- `CONFIGURATION`：缺少 Key、模型、Base URL 或非法维度；
- `AUTHENTICATION`：HTTP 401/403；
- `RATE_LIMIT`：HTTP 429；
- `CLIENT`：其他不可重试 4xx；
- `SERVER`：5xx；
- `NETWORK`：DNS、连接或 TLS 错误；
- `TIMEOUT`：超过 Embedding 超时；
- `PROTOCOL`：响应结构或向量非法。

错误分类可用于指标和结构化日志，但不得把供应商原始响应正文直接写入日志。

### 6.5 Bean 选择

通过 `gateway.cache.semantic.embedding.type` 选择唯一实现：

- `local-lexical`：默认且支持离线运行；
- `openai-compatible`：真实 HTTP Embedding。

实现通过条件化配置创建，避免多个 `EmbeddingClient` Bean 造成注入歧义。

## 7. 单请求向量复用

### 7.1 问题

当前本地实现会在查询时生成一次向量，语义未命中且生成成功后再生成一次向量。本地词法模型成本很低，但真实 API 下会重复增加延迟、调用次数和费用。

### 7.2 Probe

新增请求级 `SemanticCacheProbe`：

```java
public record SemanticCacheProbe(
        RenderedPrompt renderedPrompt,
        String namespace,
        String namespaceHash,
        String embeddingSpace,
        EmbeddingResult embedding) {
}
```

查询流程在 Embedding 成功后将 Probe 放入 `GatewayContext`。语义未命中后，写回流程必须读取并验证同一 Probe：

- Renderer 版本一致；
- 命名空间一致；
- Embedding 空间一致；
- 请求模型一致。

验证通过后直接复用向量。Probe 缺失或不兼容时跳过语义写回，不重新调用 Embedding API。这样可以用代码契约保证“每个请求最多一次 Embedding”。

Probe 只存在于请求内存中，不进入日志、指标或 Redis。

## 8. Embedding 空间标识

### 8.1 `space-id`

`space-id` 是显式配置的稳定标识，例如：

```text
qwen-text-embedding-v4-1024-v1
```

它代表以下组合：

- 供应商与服务实现；
- Embedding 模型；
- 输出维度；
- 输入规范化策略；
- 可选指令策略；
- 向量协议版本。

模型、维度、指令或规范化语义发生变化时必须创建新的 `space-id`。禁止用同一个 `space-id` 表示不同向量空间。

### 8.2 空间哈希

Redis Key 和索引使用 `space-id` 的 SHA-256 短哈希，避免模型名称中的斜杠、冒号或供应商字符影响 Key 与索引语法。完整 `space-id` 保存在索引元数据中用于校验。

## 9. Redis Stack 数据设计

### 9.1 客户端选择

普通 Hash、TTL 和 Lua 继续使用 Spring Data Reactive Redis。

Spring Data Reactive Redis 不直接暴露 Redis Search 高级命令，因此新增小型 `RedisSearchReactiveCommands` 封装，通过项目已经使用的 Lettuce Core Reactive `dispatch` 发送：

- `FT.CREATE`；
- `FT.INFO`；
- `FT.SEARCH`。

首版不引入同步 Jedis，不使用 `boundedElastic` 包装阻塞调用，也不引入 Redisson。Redis Search 命令层只负责 RESP 参数编码和响应解析，不包含业务规则。

Search 命令层维护一个生命周期受 Spring 管理、线程安全且长期复用的 Lettuce 连接，配置来源与现有 Redis 连接一致，并在应用关闭时释放。禁止按请求创建 Redis 连接。首版运行与集成测试只验收 Standalone Redis Stack；Key 的 Hash Tag 设计为后续 Cluster 支持保留同 Slot 条件，但不宣称已完成 Cluster 适配。

### 9.2 Redis Hash Key

条目 Key：

```text
llmgw:semantic:<spaceHash>:entry:{<namespaceHash>}:<promptHash>
```

命名空间容量 ZSet：

```text
llmgw:semantic:<spaceHash>:namespace:{<namespaceHash>}:entries
```

`{<namespaceHash>}` 作为 Redis Cluster Hash Tag，使同一命名空间的条目与容量 ZSet 位于同一 Slot，为原子 Lua 容量控制保留兼容性。

### 9.3 Hash 字段

每个缓存条目包含：

| 字段 | 类型 | 是否索引 | 用途 |
| --- | --- | --- | --- |
| `namespace_hash` | TAG | 是 | 租户与逻辑生成模型隔离 |
| `prompt_hash` | TAG | 否 | 去重与追踪 |
| `renderer_version` | TAG | 是 | 防止规范化协议混用 |
| `embedding_space` | TAG | 是 | 运行时校验 |
| `vector` | VECTOR | 是 | HNSW KNN |
| `response` | BINARY/STRING | 否 | JSON 缓存响应 |
| `created_at` | NUMERIC | 否 | 容量淘汰与诊断 |

Redis Key 使用真实 TTL。条目过期后由 Redis 删除，Redis Search 不再返回该文档。

### 9.4 向量编码

向量使用 little-endian `FLOAT32` 二进制格式。新增 `Float32VectorCodec` 负责：

- `float[]` 到 `byte[]`；
- `byte[]` 到 `float[]` 的测试辅助；
- 维度校验；
- 非有限值校验。

所有 Redis Search 查询向量与存储向量必须使用同一编码。

### 9.5 HNSW 索引

索引名称：

```text
llmgw-semantic-<spaceHash>-v1
```

索引元数据 Key：

```text
llmgw:semantic:<spaceHash>:schema
```

元数据保存完整 `space-id`、维度、距离算法、字段版本与 Schema Fingerprint，不保存凭据。

索引前缀：

```text
llmgw:semantic:<spaceHash>:entry:
```

索引参数：

- 数据类型：HASH；
- 算法：HNSW；
- 向量类型：FLOAT32；
- 距离：COSINE；
- 维度：来自配置；
- TAG：`namespace_hash`、`renderer_version`、`embedding_space`。

首版使用 Redis HNSW 默认图参数，避免在没有项目实测数据前暴露 `M`、`EF_CONSTRUCTION` 等调优项。后续只有在容量与召回压测证明必要时才增加配置。

### 9.6 查询

一次 `FT.SEARCH` 完成：

1. `namespace_hash` 过滤；
2. `renderer_version` 过滤；
3. `embedding_space` 过滤；
4. Top-K KNN；
5. 按向量距离升序排序；
6. 返回响应、元数据和距离。

Redis COSINE 距离转换为相似度：

```text
similarity = 1 - distance
```

转换结果限制在浮点误差允许的 `[-1, 1]` 范围内。最终是否命中仍由 `DefaultSemanticCache` 使用配置阈值决定。

### 9.7 原子写入与容量控制

写回使用 Lua 原子完成：

1. `HSET` 写入元数据、响应和向量；
2. 设置条目 TTL；
3. `ZADD` 到命名空间容量 ZSet；
4. 清理超过 TTL 时间窗口的陈旧 ZSet 成员；
5. 当条目数超过 `maxEntriesPerNamespace` 时删除最旧成员及其 Hash；
6. 为容量 ZSet 设置大于条目 TTL 的过期时间。

Lua 参数允许二进制向量和响应。脚本不读取提示词原文。

## 10. 索引生命周期

### 10.1 启动初始化

语义缓存启用且 `vector-store.type=redis-stack` 时：

1. 查询 `FT.INFO`；
2. 索引不存在则创建；
3. 索引存在则校验维度、距离算法、字段和前缀；
4. 校验单独保存的索引 Schema Fingerprint；
5. 初始化成功后设置 Ready 状态。

并发创建返回“索引已存在”时重新执行校验，不把正常竞争视为启动失败。

### 10.2 不可用与结构不匹配

- Redis 启动时暂时不可连接：网关允许降级启动，语义缓存状态为 Not Ready；
- 后续查询通过单飞初始化和熔断器半开探测重新初始化；
- 索引结构与配置不匹配：拒绝使用该索引并使显式生产 Profile 启动失败；
- 维度或空间变更：创建新索引，不修改旧索引；
- 旧索引条目依赖 TTL 自然退出，删除旧索引由运维操作显式完成。

结构不匹配属于配置或发布错误，不能通过 fail-open 长期掩盖。

## 11. 配置模型

生产演示 Profile 在真实评测通过并晋级 Policy 后的示例：

```yaml
gateway:
  cache:
    semantic:
      enabled: true
      ttl: 30m
      threshold: 0.95
      top-k: 5
      max-entries-per-namespace: 10000
      embedding:
        type: openai-compatible
        provider: bailian
        base-url: https://dashscope.aliyuncs.com/compatible-mode/v1
        api-key: ${DASHSCOPE_API_KEY:}
        model: text-embedding-v4
        dimensions: 1024
        space-id: qwen-text-embedding-v4-1024-v1
        timeout: 1s
        input-per-1k: 0.0005
        currency: CNY
      vector-store:
        type: redis-stack
        key-prefix: llmgw:semantic
        initialize-schema: true
        timeout: 200ms
```

配置约束：

- `openai-compatible` 必须配置非空 Base URL、API Key、模型、正维度和 `space-id`；
- `redis-stack` 必须配置 Key Prefix、正超时和正容量；
- 阈值必须位于 `[0, 1]`；
- `top-k` 必须大于零；
- 生产 Profile 缺少必要配置时启动失败；
- `currency` 使用 ISO 4217 代码，价格与 Currency 必须成对配置；
- 默认 `application.yml` 继续保持语义缓存关闭或本地适配器，不要求外部 Key。

`.env` 仅用于本地脚本加载，Spring 配置只读取环境变量。`.env` 已被 Git 忽略，不进入镜像或报告。

S5C 将 `gateway.cache.semantic.enabled`、阈值、维度和 `space-id` 放在独立的 Production Policy 中。仓库初始 Policy 固定 `enabled=false`；只有百炼真实评测同时达到困难负样本误命中率 0 和正样本召回率至少 85% 时，评测器才原子写入 `enabled=true` 与选中参数。评测失败时不晋级，避免“报告说不推荐、配置却已启用”的双重事实源。

## 12. 生成模型路由与缓存隔离

### 12.1 生成路由

沿用现有 Provider Registry 和路由策略：

- 普通请求可路由到 `deepseek-v4-flash`；
- 高质量或显式模型请求可路由到 `qwen3.7-max-2026-06-08`；
- 固定快照用于性能报告，避免滚动别名变化导致结果不可复现。

### 12.2 命名空间

语义缓存命名空间继续由租户与客户端请求的逻辑生成模型组成：

```text
tenant + ":" + requestedModel
```

进入 Redis 前转换为 SHA-256 `namespaceHash`。因此：

- 不同租户不能互相命中；
- DeepSeek 和 Qwen 生成结果不能互相命中；
- 同一逻辑模型的 Provider fallback 仍遵守同一个客户端模型契约；
- 指标不使用租户名或命名空间哈希作为标签。

## 13. 容错设计

### 13.1 启动配置错误

当语义缓存显式启用时，缺少 Key、Base URL、模型、维度或 `space-id` 属于启动配置错误，应立即失败，不能让每个请求重复触发同一个运行时错误。

### 13.2 运行时超时

- Embedding 默认超时：1 秒；
- Redis Search 默认超时：200 毫秒；
- 写回使用相同 Redis 超时；
- 超时后立即 fail-open，不在请求内重试。

语义缓存是优化路径，请求内重试会增加尾延迟和重试风暴风险。可恢复性由熔断器半开探测和后续独立请求承担。

### 13.3 熔断器

Embedding 与 Redis Stack 使用独立 Circuit Breaker：

- 分别统计健康状态；
- 打开时快速绕过对应依赖；
- 半开时允许少量探测；
- 认证与协议错误记录为失败，但不会执行请求内重试；
- 状态通过 Gauge 暴露。

首版默认值与现有 Resilience4j 风格保持一致：

- Failure Rate Threshold：50%；
- Sliding Window Size：20；
- Minimum Number Of Calls：10；
- Open State Wait：30 秒；
- Half-Open Permitted Calls：3。

这些参数作为语义依赖的独立配置提供，默认值有确定测试，不与生成 Provider 的熔断状态共享。

### 13.4 查询错误

Embedding 或 Redis 查询错误时：

- `semanticLookupResult=ERROR`；
- `semanticBypassReason=LOOKUP_ERROR`；
- `cacheStatus=SEMANTIC_BYPASS`；
- 跳过语义缓存写回；
- 继续现有生成模型链路。

### 13.5 写回错误

生成响应成功但 Redis 写回失败时：

- `semanticStoreResult=FAILED`；
- 返回原始生成响应；
- 不把缓存错误转换为客户端 5xx；
- 记录低基数错误分类和操作延迟。

## 14. 成本语义

现有“生成成本节省”指标继续表示语义缓存命中避免的生成模型费用。

新增 Embedding 实际成本：

```text
embeddingCost = promptTokens / 1000 × inputPer1k
```

Embedding 成本按供应商原生结算币种记录。百炼 Profile 使用 `CNY`，现有生成成本仍使用 `USD`。不同币种不得直接相减。

报告同时展示：

- 避免的生成成本；
- 实际 Embedding Token；
- 实际 Embedding 成本；
- 净节省：将 Embedding 成本按报告运行时显式提供的汇率转换为 USD 后，再从避免的生成成本中扣除。

Embedding 成本不合并到现有 Provider 实际成本指标，避免改变已有 Dashboard 和成本契约的含义。

运行时指标保留原生金额并带 `currency` 标签。汇率只用于离线报告，报告必须记录汇率数值、来源日期并将净节省标记为估算值；代码不联网自动获取汇率。

本地 Embedding 成本为零；供应商未返回 Usage 时成本标记为 Unknown，不用估算值冒充实际值。

## 15. 可观测性

### 15.1 指标

保留现有语义缓存决策、查询、写回、相似度和条目数指标，并新增：

- `gateway.semantic.embedding.requests`；
- `gateway.semantic.embedding.duration`；
- `gateway.semantic.embedding.tokens`；
- `gateway.semantic.embedding.cost`，带 `currency` 标签；
- `gateway.semantic.vector.operations`；
- `gateway.semantic.vector.duration`；
- `gateway.semantic.dependency.circuitbreaker.state`；
- `gateway.semantic.index.ready`。
- `gateway.semantic.index.documents`，来自 `FT.INFO num_docs`，用于生产报告展示活跃索引文档数。

推荐标签：

- Embedding：`provider`、`model`、`outcome`；
- Vector：`operation`、`outcome`；
- Circuit Breaker：`dependency`；
- Index：`space` 使用配置内稳定、低数量的短标识。

禁止使用提示词、Prompt Hash、租户、API Key、异常消息或 Redis Key 作为指标标签。

### 15.2 日志

结构化日志允许记录：

- Request ID；
- 依赖类型；
- 操作；
- 错误分类；
- HTTP 状态码；
- `space-id`；
- 耗时。

日志禁止记录：

- Authorization Header；
- API Key；
- 原始或规范化提示词；
- Embedding 向量；
- 缓存响应正文；
- 供应商可能回显敏感输入的完整错误正文。

### 15.3 Grafana

新增或调整面板：

- Embedding 请求成功率与 p95；
- Redis Search/Upsert p95；
- Embedding Token 与成本；
- 估算净成本节省与汇率依据；
- 两个依赖的 Circuit Breaker 状态；
- 索引 Ready 状态；
- 真实模型相似度分布。

## 16. 测试设计

### 16.1 单元测试

`OpenAiCompatibleEmbeddingClientTest` 使用 Mock HTTP Server 覆盖：

- 成功响应和 Usage；
- 401、403、429、5xx；
- 网络错误和超时；
- 空 `data`；
- 多余结果；
- 维度错误；
- 零向量；
- `NaN` 与无穷值；
- API Key 不出现在异常文本中。

其他单元测试覆盖：

- `Float32VectorCodec` 大小端和维度；
- `space-id` 与空间哈希；
- 命名空间哈希稳定性；
- Redis TAG 参数转义；
- COSINE 距离到相似度转换；
- Probe 兼容性；
- 单请求 Embedding 调用次数；
- 成本计算和 Usage 缺失语义；
- 条件 Bean 选择和配置校验。

### 16.2 Redis Stack 集成测试

使用 Testcontainers `GenericContainer` 启动固定镜像：

```text
redis/redis-stack-server:7.4.0-v8
```

覆盖：

- 索引首次创建；
- 重复初始化幂等；
- 并发初始化；
- Schema Fingerprint 校验；
- 维度不匹配拒绝启动；
- Hash 写入与响应反序列化；
- KNN 排序；
- 命名空间隔离；
- Renderer 版本隔离；
- Embedding 空间隔离；
- TTL 过期；
- 容量淘汰；
- 相同 Prompt Upsert；
- 并发写入；
- Redis 不可用时 fail-open。

默认 Maven 测试不依赖真实 API Key。Testcontainers 镜像固定版本，不使用 `latest`。

### 16.3 Pipeline 回归测试

覆盖：

- 精确命中不调用 Embedding；
- 语义命中不调用生成模型；
- 语义未命中只调用一次 Embedding；
- 未命中生成成功后复用 Probe 写回；
- 生成失败不写回；
- Embedding 查询错误继续生成；
- Redis 查询错误继续生成；
- Redis 写回错误不影响响应；
- 跨模型、跨租户不命中；
- 流式、工具调用、高随机性继续绕过；
- 新指标和成本语义正确；
- 现有精确缓存、限流和 Provider fallback 行为不变。

## 17. 真实 Embedding 评测

### 17.1 数据集

新增版本化 JSONL 数据集，目标约 150 组中英文样本，分为：

- 等价改写；
- 关键词高度重合但语义相反的困难负样本；
- 完全无关样本；
- 数字、否定、时间范围和约束条件变化；
- Agent、代码、运维和通用问答场景。

每条样本包含稳定 ID、语言、类别、左右文本和期望标签，不包含用户真实数据。

### 17.2 候选组合

必测：

- 百炼 `text-embedding-v4`，1024 维；
- 百炼 `text-embedding-v4`，2048 维。

配置 `SILICONFLOW_API_KEY` 后增加：

- SiliconFlow `Qwen/Qwen3-Embedding-8B`，1024 维；
- SiliconFlow `Qwen/Qwen3-Embedding-8B`，2048 维。

### 17.3 输出指标

- 正样本召回率；
- 困难负样本误命中率；
- 全部负样本误命中率；
- 阈值扫描表；
- p50/p95 API 延迟；
- Token Usage；
- 实际成本；
- 原生结算币种；
- 报告使用的显式汇率与日期；
- 维度对应的单向量字节数；
- 推荐模型、维度和阈值。

### 17.4 阈值选择

首要约束是困难负样本误命中率为零。在满足该约束的阈值中选择正样本召回率最高者。

该结论只代表当前版本化评测集，不宣传为普适模型结论。新增模型、维度、Renderer 或数据分布后必须重新评测。

评测工具使用 Python 3 标准库或等价的无第三方依赖实现，读取环境变量调用真实 API，输出 JSON 原始结果和中文 Markdown 报告。报告不包含 Key 或完整响应 Header。

## 18. 真实端到端验收

### 18.1 环境

- DeepSeek Key 通过 `DEEPSEEK_API_KEY` 提供；
- 百炼 Key 通过 `DASHSCOPE_API_KEY` 提供；
- SiliconFlow Key 仅在对照评测时通过 `SILICONFLOW_API_KEY` 提供；
- Redis Stack 使用固定 Docker 镜像；
- 脚本可加载被 Git 忽略且权限为 600 的 `.env`；
- 脚本不得打印环境变量值。

### 18.2 合约场景

1. DeepSeek 首次请求语义未命中并写回；
2. 等价改写命中同一 DeepSeek 逻辑模型缓存；
3. 无关请求未命中；
4. 困难负样本未命中；
5. 其他租户未命中；
6. Qwen3.7 Max 请求不能命中 DeepSeek 缓存；
7. 高温度请求绕过；
8. 工具调用请求绕过；
9. 流式请求绕过；
10. Embedding 断开后 DeepSeek 正常返回；
11. Redis Stack 断开后 DeepSeek 正常返回；
12. Redis 写回失败不改变成功响应。

### 18.3 性能场景

比较：

- 精确未命中加语义命中；
- 显式关闭缓存后的生成直连。

报告至少包含：

- 请求数和成功数；
- 语义命中率；
- QPS；
- 平均、p50、p95 延迟；
- Embedding p95；
- Redis Search p95；
- 生成成本节省；
- Embedding 实际成本；
- 估算净成本节省及汇率依据；
- Redis 活跃条目数。

## 19. 验收标准

实现完成必须同时满足：

1. `mvn clean test` 全部通过；
2. 默认测试不要求真实 API Key；
3. Redis Stack 集成测试覆盖索引、检索、TTL、容量和隔离；
4. 单次语义未命中加写回只调用一次 Embedding；
5. 困难负样本在选定阈值下误命中为零；
6. 正样本召回率目标不低于 85%，若未达到则不启用生产 Profile；
7. 真实语义命中的 p95 低于生成直连 p95；
8. 提供显式汇率后，真实报告的估算净成本节省大于零；
9. Embedding 与 Redis 故障均不导致主请求 5xx；
10. DeepSeek 与 Qwen 生成缓存完全隔离；
11. API Key 不出现在 Git Diff、日志、测试输出或报告中；
12. 默认 `semantic.enabled=false` 或本地路径行为不变；
13. Grafana 能展示真实 Embedding、Redis、熔断和成本指标；
14. README 明确区分本地演示数据与真实 API 数据。
15. Production Policy 只有在真实评测门槛通过后才为 `gateway.cache.semantic.enabled=true`。

## 20. Docker 与本地运行

现有 Compose 中的普通 Redis 7.4 镜像替换为固定 Redis Stack Server 镜像：

```text
redis/redis-stack-server:7.4.0-v8
```

Redis Stack 与现有 Redis String、Hash、Lua 和限流命令兼容，因此精确缓存与令牌桶继续使用同一实例。生产演示不使用 `latest` 标签。

本地无 Key 演示继续使用现有 `semantic-cache-demo` Profile，不强制启动真实 Embedding。

## 21. 安全边界

- API Key 只从环境变量读取；
- `.env` 必须被 Git 忽略并设置为 600 权限；
- 不在配置文件中提供真实 Key；
- 不把 Key 放进命令参数、测试参数或 Markdown；
- 不记录原始提示词、规范化提示词或向量；
- Redis Key 使用哈希后的命名空间；
- 生产报告只保存聚合指标和人工构造样本结果；
- 外部 Embedding 请求只发送完成语义表示所需的规范化文本；
- 认证错误的日志不得包含供应商原始请求 Header。

## 22. 备选方案与取舍

### 22.1 生成和 Embedding 全部使用 Qwen

优点是账号、账单和供应商管理简单。缺点是降低多供应商路由与故障隔离的展示价值，且生成模型与 Embedding 同源并不会天然提升缓存正确率。因此不采用单供应商绑定。

### 22.2 只接百炼，不做真实对照评测

实现最简单，但无法证明模型、维度和阈值选择来自项目数据。S5 保留同一通用客户端对 SiliconFlow 的配置能力，并在有 Key 时执行真实对照评测。

### 22.3 使用同步 Jedis

Jedis 对 Redis Search 提供高级 Java API，但属于同步客户端。通过 `boundedElastic` 包装会引入额外线程调度和阻塞资源治理问题。项目以 WebFlux 为核心，因此首版选择 Lettuce Reactive 自定义 Search 命令层。

### 22.4 引入 Redisson

Redisson 能提供更多 Redis 抽象，但为了三个 Search 命令增加大型客户端依赖不符合最小复杂度原则。

### 22.5 首版加入 Reranker

可能提高准确率，但需要持久化候选文本并再次外发，扩大隐私与延迟边界。首版不采用；只有当困难负样本评测证明单阶段 Embedding 无法达到验收标准时，才单独设计 S5.2。

## 23. 风险与缓解

| 风险 | 缓解方式 |
| --- | --- |
| 语义误命中返回错误答案 | 困难负样本、零误命中约束、保守阈值、严格资格门禁 |
| Embedding API 增加尾延迟 | 1 秒超时、无请求内重试、独立熔断、真实 p95 报告 |
| Redis Search 不可用 | 200 毫秒超时、fail-open、独立熔断、Ready 指标 |
| 模型或维度切换污染索引 | 显式 `space-id`、每空间独立索引、Schema Fingerprint |
| HNSW 内存增长 | TTL、每命名空间容量上限、1024/2048 维实测选型 |
| 供应商模型滚动升级 | 评测记录模型 ID；生成报告使用固定快照；空间变化时新建索引 |
| 真实 API 测试波动 | 默认测试使用 Mock；真实测试单独运行并保存时间戳报告 |
| Secret 泄漏 | 环境变量、忽略 `.env`、日志脱敏、提交前 Secret 扫描 |
| 重复 Embedding 成本 | 请求级 Probe，写回时强制复用 |
| Redis 容量竞态 | 同 Slot Key 与原子 Lua 容量控制 |

## 24. 实施阶段划分

详细任务已拆分为三份可独立验收的中文实施计划：

- `docs/superpowers/plans/2026-07-11-semantic-cache-s5a-embedding-adapter.md`；
- `docs/superpowers/plans/2026-07-11-semantic-cache-s5b-redis-stack-vector-store.md`；
- `docs/superpowers/plans/2026-07-11-semantic-cache-s5c-production-evaluation.md`。

高层顺序为：

1. 调整 Embedding 契约、配置和条件 Bean；
2. 实现 HTTP Embedding 客户端及单元测试；
3. 实现向量编码、Redis Search 命令层和索引管理；
4. 实现 Redis Stack VectorStore、TTL 与容量脚本；
5. 实现请求级 Probe、容错、成本与指标；
6. 增加 Testcontainers 集成测试和 Pipeline 回归测试；
7. 更新 Compose、生产演示 Profile 和 Dashboard；
8. 执行真实模型评测、阈值选择与端到端压测；
9. 更新中文文档、性能报告和面试讲解材料。

## 25. 预期交付物

- `OpenAiCompatibleEmbeddingClient`；
- `EmbeddingResult` 与请求级 `SemanticCacheProbe`；
- `Float32VectorCodec`；
- `RedisSearchReactiveCommands`；
- `RedisVectorIndexManager`；
- `RedisStackVectorStore`；
- Redis 原子容量控制 Lua；
- 条件化生产配置；
- Redis Stack Testcontainers 集成测试；
- 真实 Embedding 评测数据集与工具；
- 真实端到端 Smoke/Benchmark 脚本；
- 中文评测与性能报告；
- Grafana 面板和 README 更新。

## 26. 参考资料

- [DeepSeek API 官方文档](https://api-docs.deepseek.com/)
- [DeepSeek 模型列表](https://api-docs.deepseek.com/api/list-models)
- [DeepSeek 官方价格](https://api-docs.deepseek.com/quick_start/pricing?article_id=article_1779470751466_8)
- [阿里云百炼文本 Embedding](https://help.aliyun.com/zh/model-studio/text-embedding-synchronous-api)
- [阿里云百炼模型价格](https://help.aliyun.com/zh/model-studio/model-pricing)
- [Qwen 文本 Embedding](https://docs.qwencloud.com/developer-guides/embeddings/text-embedding)
- [Qwen 文本生成模型](https://docs.qwencloud.com/developer-guides/getting-started/text-generation-models)
- [Qwen3 Embedding 官方仓库](https://github.com/QwenLM/Qwen3-Embedding)
- [SiliconFlow Embedding API](https://api-docs.siliconflow.cn/docs/api/embeddings-post)
- [Redis Vector Search Java 示例](https://redis.io/docs/latest/develop/clients/jedis/vecsearch/)
- [Redis Stack Server 官方镜像](https://hub.docker.com/r/redis/redis-stack-server/tags)
