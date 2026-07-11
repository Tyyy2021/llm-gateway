# 语义缓存 S4 演示与证据设计

日期：2026-07-11
状态：可进入实施计划
里程碑：M3-S4 演示与证据

## 背景

M3-S1 至 M3-S3 已完成本地语义缓存核心、请求管线集成，以及成本与可观测性契约。S4 的剩余工作是在 S5 引入外部 Embedding 或向量存储适配器之前，通过一套本地、可重复的流程证明这些能力确实有效。

S4 是证据建设里程碑，不是重新实现一套语义缓存。它必须复用现有的 `EmbeddingClient`、`VectorStore`、`SemanticCacheStage`、成本服务、Prometheus 端点和 Grafana 仪表盘。

## 目标

1. 提供无需外部 API Key 的演示，并稳定产生一次语义未命中和随后一次语义命中。
2. 证明语义命中能够避免调用 Provider，同时不破坏精确缓存语义。
3. 将语义命中的延迟、吞吐和节省成本与显式关闭缓存的基线进行对比。
4. 暴露稳定的语义指标，用于解释命中、未命中、绕过、错误、相似度和本地条目数量。
5. 提交一份简洁的性能报告和 README 操作流程，确保可以在本地重复验证。

## 非目标

- 不实现 OpenAI 兼容的 Embedding 适配器。
- 不接入 Redis Stack、pgvector、Milvus 或其他外部向量数据库。
- 不处理分布式缓存一致性或多实例容量测试。
- 不开放跨租户缓存共享。
- 不将本地词法 Embedding 宣传为生产级语义模型。
- 不改变默认的 `semantic.enabled=false` 行为。

## 备选方案

### 方案 A：只在 README 中提供手工演示

新增一个 Profile 和几条 `curl` 命令。该方案实现快，但无法生成稳定的性能与成本证据，也无法在响应头契约回归时自动失败。

### 方案 B：扩展现有精确缓存压测脚本

在 `scripts/benchmark-cache-cost.sh` 中增加语义阶段。该方案可以复用代码，但会将精确缓存预热、Single-Flight 行为、语义提示词对和绕过基线混在同一个脚本中，报告也会更难解释。

### 方案 C：独立的语义缓存演示与压测

新增独立 Profile 和脚本，同时复用现有 Shell 约定与 Prometheus 数据。该方案不会影响已有精确缓存证据，并且可以为语义行为提供明确的断言和报告。

## 决策

采用方案 C。

新增独立的 `semantic-cache-demo` Profile 和 `scripts/benchmark-semantic-cache.sh`。现有精确缓存压测脚本保持不变，必要时只补充相关文档链接。

## 演示架构

演示 Profile 使用：

- 现有开发虚拟密钥，以及另一租户下的第二把演示专用虚拟密钥；
- 开启精确缓存，使不同提示词仍然经过真实的缓存顺序；
- 开启语义缓存，并采用租户级命名空间；
- `LocalLexicalEmbeddingClient`；
- `InMemoryVectorStore`；
- 带固定延迟和定价配置的 Mock Provider；
- Prometheus 和现有 Grafana Provisioning。

生产默认 Profile 保持不变，其中语义缓存继续默认关闭。

## 确定性请求流程

每次压测生成一个由两个提示词共同携带的唯一运行标识，避免已有内存条目影响当前结果。

1. **种子请求**使用提示词 A。
   - 预期精确缓存结果：未命中。
   - 预期语义缓存结果：未命中。
   - 预期响应来源：Provider。
   - 成功响应写入精确缓存和语义缓存。
2. **语义命中阶段**使用提示词 B。
   - 提示词 B 与提示词 A 并非逐字节相同，因此两者的精确缓存 Key 不同。
   - 提示词 B 保留相同词法 Token，只做确定性的表面变化，因此本地 Embedding 相似度高于配置阈值。
   - 预期语义缓存结果：命中。
   - 预期响应来源：缓存。
   - 不返回 Provider 响应头，并且语义命中结果不会写入精确缓存。
3. **绕过阶段**携带 `x-gateway-cache: off` 重复提示词 B。
   - 预期缓存结果：绕过。
   - 预期响应来源：Provider。
   - 该阶段提供延迟和实际成本基线。
4. **负向控制**各执行一次。
   - 无关提示词必须未命中并调用 Provider。
   - 高温度请求必须绕过语义查询。
   - 另一租户的请求不得复用第一个租户的条目。

性能阶段只在种子请求完成后运行，避免内存向量存储发生冷启动竞争。

## 证据契约

如果没有观察到全部必需响应头，压测脚本必须以非零状态退出：

- 种子请求：`x-gateway-cache=SEMANTIC_MISS`、`x-gateway-semantic-cache=MISS`、`x-gateway-served-by=provider`；
- 语义命中阶段：`x-gateway-cache=SEMANTIC_HIT`、`x-gateway-semantic-cache=HIT`、`x-gateway-served-by=cache`；
- 语义命中阶段：不得出现 `x-gateway-provider`；
- 绕过阶段：缓存被绕过，并且存在 Provider 响应头。

脚本输出：

- TSV 格式的原始请求结果；
- 文本格式的 curl 错误日志；
- Prometheus 指标快照；
- 自动生成的 Markdown 报告，包含请求数、HTTP 错误、缓存状态、QPS、平均延迟、P50、P95 和 P99；
- 从指标中提取的语义决策次数，以及实际成本与节省成本证据。

提交到仓库的报告必须明确标注 Provider 是带延迟的本地 Mock，不得将其吞吐数据描述为外部模型性能。

## 可观测性补全

S3 已经暴露语义决策、查询与写入耗时、Fail-Open 错误、响应头、日志和节省成本语义。S4 补齐原始语义缓存设计中尚缺少的两项证据：

1. `gateway.semantic.cache.similarity`
   - 当查询存在候选相似度时，记录 Micrometer Distribution Summary。
   - 同时记录已接受的命中和低于阈值的候选，使阈值调优过程可观测。
   - 标签：`model` 和 `result=hit|miss`。
2. `gateway.semantic.cache.entries`
   - 为本地内存适配器注册 Gauge。
   - 在惰性清理过期数据后统计有效条目数量。
   - 只使用 `namespace_scope` 标签，不将租户名称暴露为指标标签。

Micrometer 暴露到 Prometheus 后的名称分别为 `gateway_semantic_cache_similarity` 和 `gateway_semantic_cache_entries`。

演示还必须验证已经稳定的指标：

- `gateway_semantic_cache_decisions_total`；
- `gateway_semantic_cache_lookup_duration_seconds`；
- `gateway_semantic_cache_store_duration_seconds`；
- `gateway_semantic_cache_errors_total`；
- `gateway_cost_usd_total`；
- `gateway_cost_saved_usd_total`。

## Grafana 变更

在现有 Overview 仪表盘中增加紧凑的语义缓存区域：

- 命中、未命中和绕过速率；
- 查询 P95 延迟；
- 按结果区分的相似度分布或平均值；
- 当前本地条目数量；
- Fail-Open 错误率；
- 语义命中节省成本。

所有面板必须使用现有低基数标签，不得包含租户或提示词文本。

## 错误处理

- 健康检查失败或缺少必需命令时，压测立即停止。
- 单次请求失败记录到原始输出，并汇总到报告中。
- 即使所有 HTTP 响应都是 2xx，只要契约检查失败，脚本仍以非零状态退出。
- 指标采集失败必须明确报告，并阻止该次报告被视为有效结果。
- 网关中的语义查询或写入失败继续保持 Fail-Open；演示通过错误指标报告问题，不改变请求行为。

## 测试策略

### 单元测试

- 语义查询保留低于阈值的最佳相似度，用于指标记录；
- 语义命中以 `result=hit` 记录相似度；
- 低于阈值的未命中以 `result=miss` 记录相似度；
- 向量存储没有结果时，不记录虚构的相似度；
- 内存条目 Gauge 能反映写入、替换、容量淘汰和 TTL 惰性清理；
- Profile 绑定能够开启语义缓存，同时不改变默认属性。

### 回归测试

- 现有语义核心、请求管线、成本和可观测性测试全部保持通过；
- 精确缓存命中仍然跳过语义查询；
- 语义命中仍然不会写入精确缓存；
- 关闭缓存、高温度、模型隔离和租户隔离行为保持不变。

### 本地验证

- 启动 Redis、Prometheus 和 Grafana；
- 使用 `semantic-cache-demo` 启动网关；
- 执行语义缓存压测脚本；
- 检查生成的报告和 Prometheus 指标快照；
- 确认 Grafana 仪表盘能够加载新增面板。

## 文档

README 需要补充：

- 完整启动命令；
- 由未命中、命中和绕过组成的三请求流程；
- 压测命令和输出位置；
- 明确说明本地词法 Embedding 和 Mock Provider 数据只用于基础设施演示；
- 指向已提交语义缓存报告和设计文档的链接。

在 S1-S4 完成后，更新语义缓存设计状态，不再保留“等待实现”的描述。

## 预期文件变更

- 新建 `src/main/resources/application-semantic-cache-demo.yml`。
- 新建 `scripts/benchmark-semantic-cache.sh`。
- 在完成本地验证后，新建 `docs/performance/latest-semantic-cache-report.md`。
- 修改语义查询和本地向量存储的可观测性代码。
- 修改相关单元测试和契约测试。
- 修改 `observability/grafana/dashboards/llm-gateway-overview.json`。
- 修改 `README.md` 和 `docs/design/semantic-cache-design.md`。

## 验收标准

满足以下条件后，S4 才算完成：

1. 无需外部 LLM 或 Embedding API Key 即可启动演示。
2. 脚本中的种子请求是语义未命中，并由 Provider 提供响应。
3. 一个不同但等价的提示词能够语义命中，由缓存提供响应且不调用 Provider。
4. 关闭缓存后请求到达 Provider，并提供实际成本基线。
5. 负向控制能够证明无关、高温度和跨租户请求不会被复用。
6. 暴露相似度和本地条目数量指标，并且不引入高基数标签。
7. 生成的报告包含延迟、吞吐、命中状态、实际成本和节省成本证据。
8. Grafana 展示语义缓存相关面板。
9. README 命令能够重复整个流程。
10. Maven 全量测试通过。

## S5 边界

只有在上述验收标准全部通过后才进入 S5。真实 Embedding 和向量存储适配器必须复用现有端口，不得成为 S4 演示的隐藏依赖。
