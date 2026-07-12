# S5A / S5B 双 Review 修复设计

**Date:** 2026-07-12

**Status:** 用户已批准

**Scope:** 修复 `aabdc98..a6b323b` 双 Review 确认的问题，不扩展 S5C 功能

## 1. 目标

本设计修复以下问题，并让 Draft PR #1 重新达到提交前双 Review 门禁：

1. 语义缓存同步异常绕过 Reactor Fail-Open；
2. 内存向量检索在锁内重复复制向量；
3. 熔断等待时长的项目校验与 Resilience4j 2.2.0 不一致；
4. `semantic.enabled=false` 时 Redis 索引初始化仍可能阻断启动；
5. Redis Index Name 不能按 `keyPrefix` 隔离部署；
6. Redis HASH TAG 对包含逗号的 Space ID 产生错误分词；
7. Semantic TTL 和 Redis 逻辑 DB 缺少启动期校验。

## 2. 明确不做

- 不保留或迁移 v1 Redis 语义缓存命中；用户已确认缓存可以重建。
- 不自动删除旧 v1 Index、Metadata 或 Entry Key，避免部署时执行破坏性操作。
- 不增加 v1/v2 双读、后台迁移器或运行期兼容分支。
- 不改变精确缓存、Provider 路由、S5C 评测门槛或默认本地 Demo 行为。
- 不把“双 Manager 并发建索引测试”和“Gauge 周期刷新”升级为本轮合入阻断；前者可作为硬化测试补充。

## 3. Schema v2 与数据边界

### 3.1 Key 与 Index 身份

`RedisSemanticCacheKeyFactory` 增加标准化 `prefixHash`，计算方式为：

```text
normalizedPrefix = keyPrefix 去掉尾部冒号
prefixHash = SHA-256(normalizedPrefix) 的前 16 个小写十六进制字符
spaceHash = SHA-256(spaceId) 的前 16 个小写十六进制字符
```

Schema v2 使用以下身份：

```text
Index Name:
llmgw-semantic-<prefixHash>-<spaceHash>-v2

Entry Prefix:
<keyPrefix>:v2:<spaceHash>:entry:

Entry Key:
<keyPrefix>:v2:<spaceHash>:entry:{<namespaceHash>}:<promptHash>

Namespace Capacity Key:
<keyPrefix>:v2:<spaceHash>:namespace:{<namespaceHash>}:entries

Metadata Key:
<keyPrefix>:v2:<spaceHash>:schema
```

这使同一 Redis DB 中不同 `keyPrefix` 的部署拥有不同 Index Name，也让 v2 Entry 不会与旧 v1 Hash 混合。旧 Key 继续按原 TTL 过期；旧 Index 待 v2 稳定后人工清理。

### 3.2 TAG 值编码

新增 `RedisTagValueCodec`，使用 UTF-8 与无 Padding 的 URL-safe Base64：

```text
encode(value) = Base64.getUrlEncoder().withoutPadding()
                      .encodeToString(value.getBytes(UTF_8))
```

Writer 在写入以下 Hash 字段前编码：

- `renderer_version`
- `embedding_space`

Search 在构造 TAG Filter 时使用相同编码；返回结果仍与编码后的字段比较，但对上层构造 `SemanticCacheCandidate` 时继续使用 Query 中的原始 Renderer Version 和 Space ID。`namespace_hash` 已是固定的小写 SHA-256，因此不再二次编码。

Base64URL 不包含默认逗号分隔符，但包含大小写。Schema 必须显式声明：

```text
namespace_hash TAG SEPARATOR "," CASESENSITIVE
renderer_version TAG SEPARATOR "," CASESENSITIVE
embedding_space TAG SEPARATOR "," CASESENSITIVE
```

Redis 官方文档说明 HASH TAG 默认以逗号分隔，因此编码、显式 Schema 与查询三者必须保持同一合同：
https://redis.io/docs/latest/develop/ai/search-and-query/advanced-concepts/tags/

### 3.3 Schema 结构校验

`RedisIndexAttribute` 增加：

```java
String tagSeparator;
boolean caseSensitive;
```

`RedisIndexInfoParser` 从 `FT.INFO attributes` 解析 `SEPARATOR`，并识别 `CASESENSITIVE`。固定镜像的 RESP3/JSON 逻辑形态为 `"flags":["CASESENSITIVE"]`，但项目固定的 RESP2/Lettuce `NestedMultiOutput` 实际把它解码成 attribute 末尾的 standalone `CASESENSITIVE` token。Parser 只在 attribute 边界把这个唯一合法奇数尾标记规范化为 flags 列表；root、definition、其他奇数结构和畸形 flags 仍作为协议错误。`RedisVectorIndexManager.requireTag()` 必须同时校验：

- `type == TAG`；
- `tagSeparator == ","`；
- `caseSensitive == true`。

Schema Fingerprint 升为 v2，并纳入以下规范文本：

```text
schema-version=2
prefix=<v2 index prefix>
namespace_hash=TAG,SEPARATOR_COMMA,CASESENSITIVE,RAW_SHA256
renderer_version=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1
embedding_space=TAG,SEPARATOR_COMMA,CASESENSITIVE,BASE64URL_NOPAD_UTF8_V1
vector=HNSW,FLOAT32,<dimensions>,COSINE
```

已有同名 Index 的任意 Separator、Case、维度、距离算法或 Prefix 不匹配都必须在启动期抛 `RedisSchemaMismatchException`。

## 4. Fail-Open 与内存检索

### 4.1 同步异常进入 Reactor

`SemanticCacheStage` 在调用接口时增加订阅期延迟：

```java
Mono.defer(() -> semanticCache.lookup(context))
Mono.defer(() -> semanticCache.store(context, response))
```

这样，无论实现返回 `Mono.error`，还是在返回 `Mono` 前同步抛错，都会走现有 Lookup Bypass 或 Store Fail-Open 分支。Lookup 同步错误继续调用 Provider；Store 同步错误继续返回已经成功的 Provider Response。

不吞掉 Provider、序列化管线或 Stage 外部错误；Fail-Open 只包围 Semantic Cache 接口调用。

### 4.2 消除每候选向量复制

保留 `SemanticCacheQuery.vector()` 与 `SemanticCacheEntry.embedding()` 的公共防御性复制合同。新增不暴露数组的包级相似度路径：

```java
// SemanticCacheQuery
float cosineSimilarity(SemanticCacheEntry entry)

// SemanticCacheEntry
float cosineSimilarity(float[] queryVector)
```

`InMemoryVectorStore.search()` 调用 `query.cosineSimilarity(entry)`，由两个 Record 内部字段直接完成计算。外部调用者仍拿不到内部数组，查询也不再为每个候选生成两份数组副本。

测试在 2,000 个 1,024 维候选上预热后读取当前线程分配字节数；修复前约产生 16 MiB 以上向量副本，修复后预算设为 8 MiB 以下，兼顾 Stream/结果对象的正常分配。

## 5. 启动配置与生命周期

### 5.1 禁用态 Redis 初始化

保持 Redis Adapter 按 `vector-store.type=redis-stack` 装配，避免在 `DefaultSemanticCache` 仍依赖 `VectorStore` 时制造缺 Bean 回归。新增真实生产边界 `RedisVectorIndexLifecycle`，由 `RedisVectorIndexManager` 实现、由 `RedisVectorIndexInitializer` 依赖；这样测试可用最小生命周期替身验证零调用，而不需要增加仅供测试使用的构造器。Initializer 保存 `semantic.enabled` 快照，并在 `run()` 第一行执行：

```java
if (!enabled) {
    return;
}
```

Redis Search Client 构造本身不执行 FT 命令；禁用态没有 Lookup/Store，也不再由 Runner 连接、创建或校验 Index。因此 S5C 的“Redis Profile 已配置、Production Policy 尚未晋级”可以正常启动。

### 5.2 Duration 校验

`SemanticCacheConfigurationValidator` 新增安全的毫秒下限检查，捕获 `Duration.toMillis()` 溢出。规则为：

- Semantic TTL：非空且 `toMillis() >= 1`；
- Embedding 与 Vector Store 的 `wait-duration-open`：非空且 `toMillis() >= 1`；
- Redis Vector Store Timeout：非空且 `toMillis() >= 1`，因为 FT.SEARCH 参数使用整数毫秒。

错误信息由项目 Validator 统一产生，不把 Resilience4j 或 Redis 的底层消息暴露为首个启动诊断。

`SemanticDependencyGuard` 构造器显式依赖 `SemanticCacheConfigurationValidator`，强制 Spring 在构建 Circuit Breaker 前完成 Validator 生命周期。

### 5.3 Redis DB 0

`RedisSearchClientConfiguration.redisUri()` 对两条配置路径都拒绝非零 DB：

- `spring.data.redis.database`；
- `spring.data.redis.url` 中携带的 DB。

统一错误：

```text
Semantic Redis Search requires database 0
```

固定镜像 `redis/redis-stack-server:7.4.0-v8` 已实测在 DB 3 返回 `Cannot create index on db != 0`。

## 6. 测试设计

所有生产修改遵守 RED-GREEN，每个问题先看到对应测试因原缺陷失败。

### 6.1 S5A

- `SemanticCacheStageTest`
  - Lookup 同步 throw 时调用 Provider 并标记 `LOOKUP_ERROR`；
  - Store 同步 throw 时保留 Provider Response 并标记 `FAILED`。
- `InMemoryVectorStoreTest`
  - 公共数组访问器继续防御性复制；
  - 2,000 × 1,024 搜索分配量低于 8 MiB。
- `SemanticCacheConfigurationValidatorTest`
  - 999,999ns 的 Breaker Wait 被项目 Validator 拒绝；
  - 1ms 被接受。
- Spring Context Test
  - Guard 在 Validator 之后创建，错误信息来自 Validator。

### 6.2 S5B

- `RedisVectorIndexInitializerTest`
  - `semantic.enabled=false` 时 Manager 零调用；
  - enabled 时保持现有初始化行为。
- `RedisSemanticCacheKeyFactoryTest`
  - 不同 Prefix + 相同 Space 产生不同 v2 Index Name；
  - Entry/Metadata/Capacity Key 含 v2 边界。
- `RedisTagValueCodecTest`
  - 逗号、大小写、Unicode 可逆；编码不包含逗号。
- `RedisIndexInfoParserTest` 与 `RedisVectorIndexManagerIntegrationTest`
  - 解析/校验 Separator 与 Case；错误 Schema 启动失败。
- `RedisStackVectorStoreIntegrationTest`
  - `space-id="Provider,Model-中文-v1"` 能写入并命中。
- `SemanticCacheConfigurationValidatorTest`
  - Null、零、负数、亚毫秒 TTL 被拒绝；1ms 通过。
- `RedisSearchClientConfigurationTest`
  - DB 0 的 Host/Port 和 URL 路径通过；DB 3 两条路径都失败。
- `SemanticRedisAdapterConfigurationTest`
  - 禁用 + Redis Stack Profile 的 Context 可以启动且不会执行 Index 初始化。

## 7. 部署与回滚

1. 发布 v2 时不删除 v1 资源；所有新实例只读写 v2。
2. 避免长时间混跑 v1/v2；灰度只用于健康检查，不依赖跨版本缓存命中。
3. v2 首次上线命中率从零开始，Provider 调用量、延迟和费用会短暂增加。
4. v2 稳定且回滚窗口结束后，由运维显式删除 v1 Index 和残留 Key。
5. 若回滚到 v1，旧 v1 缓存可能仍存在；即使已清理，也只会重新预热，不影响业务数据正确性。

## 8. 验收门禁

- 聚焦 RED 测试均先因目标缺陷失败，再在最小实现后通过；
- `mvn clean test` 全量通过；
- `git diff --check` 通过；
- Skill Review 无 Critical / Important；
- 真正的 `codex review --uncommitted` 无 P0 / P1 / P2；
- 任一 Review 发现问题时，修复、复测并重新执行两层 Review；
- 不读取、打印或提交 `.env`；
- 未获得单独提交授权前，不创建代码 Commit。
