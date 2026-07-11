# 语义缓存 S5B Redis Stack 向量存储 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 S5A 的真实 Embedding 契约之上，实现生产级 Redis Stack HNSW 向量存储、Schema 生命周期、原子 TTL/容量控制、独立容错与完整集成测试。

**Architecture:** 普通 Hash、TTL 与 Lua 继续走 Spring Data Reactive Redis；`FT.CREATE`、`FT.INFO`、`FT.SEARCH` 由一个只允许三类命令的 Lettuce Reactive 封装发送，并复用一条生命周期受管的 Standalone 连接。每个 Embedding Space 拥有独立索引和 Schema Fingerprint，`RedisStackVectorStore` 在查询/写入前单飞确认索引 Ready，并通过 S5A 的 Vector Store Circuit Breaker 在运行时 fail-open。

**Tech Stack:** Java 21、Spring Boot 3.3.13、Spring Data Redis Reactive 3.3.13、Lettuce Core 6.3.2.RELEASE、Redis Stack Server `7.4.0-v8`、Redis Search HNSW/COSINE、Reactor、Micrometer、Jackson、JUnit 5、Testcontainers 1.19.8、Maven。

## Global Constraints

- 必须先完成并通过 `2026-07-11-semantic-cache-s5a-embedding-adapter.md` 的 Completion Gate。
- 生产向量存储固定使用 Redis Stack HNSW、`FLOAT32`、`COSINE`；不引入 Redisson、Jedis、Milvus、pgvector 或 Elasticsearch。
- Redis Search 只通过 Lettuce Reactive `dispatch` 发送 `FT.CREATE`、`FT.INFO`、`FT.SEARCH`，不得用同步命令或 `boundedElastic` 包装阻塞调用。
- Redis Search 连接长期复用，禁止按请求创建连接；S5 首版只验收 Standalone，不宣称支持 Cluster 或 Sentinel。
- Redis Stack 测试镜像固定为 `redis/redis-stack-server:7.4.0-v8`，禁止使用 `latest`。
- Redis 只保存 Namespace Hash、Prompt Hash、Renderer 版本、Embedding Space、向量、响应和创建时间，不保存原始或规范化 Prompt。
- 向量编码固定为 little-endian `FLOAT32`，写入与查询必须使用同一个 Codec。
- Redis Search 默认超时 200 毫秒，不做请求内重试；Embedding 与 Vector Store 使用不同 Circuit Breaker。
- Redis 暂时不可用允许网关降级启动；可连接但 Schema 不匹配必须在显式生产 Profile 启动时失败。
- Runtime 指标不得使用租户、Namespace Hash、Prompt Hash、Redis Key、异常消息、响应正文或向量作为标签。
- S5 首版不加入 Reranker；Reranker 只在 S5C 评测无法达到困难负样本门槛时另立方案。
- 默认 `gateway.cache.semantic.enabled=false`、`local-lexical` 与 `in-memory` 行为保持不变。
- 每个任务严格执行 TDD，并只提交该任务列出的文件；`.env` 永不进入 Git。
- 设计依据：`docs/superpowers/specs/2026-07-11-semantic-cache-s5-production-adapters-design.md`。

## File Structure

### 新增 Redis 基础文件

- `src/main/java/com/llmgateway/semantic/redis/Float32VectorCodec.java`：little-endian `float[]`/`byte[]` 编解码与校验。
- `src/main/java/com/llmgateway/semantic/redis/RedisTagEscaper.java`：Redis Search TAG 查询值转义。
- `src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactory.java`：Space Hash、Entry Key、容量 ZSet、索引名和元数据 Key。
- `src/main/java/com/llmgateway/semantic/redis/LettuceRedisSearchConnection.java`：懒连接、单飞重连和关闭生命周期。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchCommand.java`：只允许三条 FT 命令的 `ProtocolKeyword`。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchReactiveCommands.java`：Lettuce Reactive `dispatch` 封装。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchFailure.java`：Search 命令稳定错误分类。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchException.java`：不暴露命令参数的 Search 异常。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchHit.java`：一个 FT.SEARCH 文档和字段 Map。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchResult.java`：FT.SEARCH 总数与命中列表。
- `src/main/java/com/llmgateway/semantic/redis/RedisSearchResponseParser.java`：RESP2 嵌套数组解析。

### 新增索引与存储文件

- `src/main/java/com/llmgateway/semantic/redis/RedisVectorSchema.java`：索引名称、前缀、空间、维度和 Fingerprint。
- `src/main/java/com/llmgateway/semantic/redis/RedisIndexAttribute.java`：FT.INFO 字段结构。
- `src/main/java/com/llmgateway/semantic/redis/RedisIndexInfo.java`：FT.INFO 的业务所需子集。
- `src/main/java/com/llmgateway/semantic/redis/RedisIndexInfoParser.java`：解析 Index Definition 与 Attributes。
- `src/main/java/com/llmgateway/semantic/redis/RedisSchemaMismatchException.java`：结构不匹配的发布错误。
- `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexManager.java`：单飞初始化、创建、校验和 Ready Gauge。
- `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexInitializer.java`：启动期初始化与“连接失败降级/结构错误失败”边界。
- `src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriter.java`：二进制序列化与原子 Lua 执行。
- `src/main/java/com/llmgateway/semantic/redis/RedisVectorTelemetry.java`：Search/Upsert 计数和延迟。
- `src/main/java/com/llmgateway/semantic/redis/RedisStackVectorStore.java`：`VectorStore` 的生产实现。
- `src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java`：条件化 RedisURI、连接、Raw Template 与命令 Bean。
- `src/main/resources/redis/semantic_cache_upsert.lua`：Hash、TTL、ZSet 与容量淘汰原子脚本。

### 修改生产文件

- `pom.xml`：增加 Testcontainers JUnit 依赖，不增加第二 Redis 客户端。
- `src/main/java/com/llmgateway/config/GatewayProperties.java`：扩展 `SemanticVectorStore`。
- `src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java`：校验 Redis Stack 配置与首版拓扑边界。
- `src/main/java/com/llmgateway/config/SemanticAdapterConfiguration.java`：条件化创建 `RedisStackVectorStore`。

### 新增测试文件

- `src/test/java/com/llmgateway/semantic/redis/Float32VectorCodecTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisTagEscaperTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactoryTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisSearchClientConfigurationTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisSearchResponseParserTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisIndexInfoParserTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisStackIntegrationTestSupport.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisSearchReactiveCommandsIntegrationTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisVectorIndexManagerIntegrationTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriterIntegrationTest.java`
- `src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java`
- `src/test/java/com/llmgateway/config/SemanticRedisAdapterConfigurationTest.java`

---

### Task 1: 实现向量编码、TAG 与 Key 基础组件

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/redis/Float32VectorCodec.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisTagEscaper.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactory.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/Float32VectorCodecTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisTagEscaperTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactoryTest.java`

**Interfaces:**
- Consumes: S5A 的 `space-id`、完整 64 位十六进制 Namespace Hash 与 Prompt Hash。
- Produces: `byte[] Float32VectorCodec.encode(float[] vector, int expectedDimensions)`、`float[] decode(byte[] bytes, int expectedDimensions)`、`String RedisTagEscaper.escape(String value)` 和确定性 Redis Key API。

- [ ] **Step 1: Write failing vector codec tests**

```java
@Test
void encodesLittleEndianFloat32AndRoundTrips() {
    Float32VectorCodec codec = new Float32VectorCodec();

    byte[] encoded = codec.encode(new float[]{1.0f, -2.5f}, 2);

    assertThat(encoded).containsExactly(new byte[]{
            0x00, 0x00, (byte) 0x80, 0x3f,
            0x00, 0x00, 0x20, (byte) 0xc0});
    assertThat(codec.decode(encoded, 2)).containsExactly(1.0f, -2.5f);
}

@Test
void rejectsDimensionAndNonFiniteValues() {
    Float32VectorCodec codec = new Float32VectorCodec();

    assertThatThrownBy(() -> codec.encode(new float[]{1.0f}, 2))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Vector dimensions do not match configuration");
    assertThatThrownBy(() -> codec.encode(new float[]{Float.NaN}, 1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Vector contains a non-finite value");
    assertThatThrownBy(() -> codec.decode(new byte[5], 1))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Vector byte length does not match configuration");
}
```

- [ ] **Step 2: Write failing TAG and Key tests**

```java
@Test
void escapesEveryRedisTagPunctuationCharacter() {
    assertThat(RedisTagEscaper.escape("qwen/text-v1 (prod)"))
            .isEqualTo("qwen\\/text\\-v1\\ \\(prod\\)");
}

@Test
void buildsHashtaggedKeysWithoutRawTenantOrModel() {
    RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
            "llmgw:semantic:",
            "qwen-text-embedding-v4-1024-v1");
    String namespaceHash = "a".repeat(64);
    String promptHash = "b".repeat(64);

    assertThat(keys.spaceHash()).hasSize(16).matches("[0-9a-f]{16}");
    assertThat(keys.entryKey(namespaceHash, promptHash)).isEqualTo(
            "llmgw:semantic:" + keys.spaceHash()
                    + ":entry:{" + namespaceHash + "}:" + promptHash);
    assertThat(keys.namespaceEntriesKey(namespaceHash)).isEqualTo(
            "llmgw:semantic:" + keys.spaceHash()
                    + ":namespace:{" + namespaceHash + "}:entries");
    assertThat(keys.indexName()).isEqualTo("llmgw-semantic-" + keys.spaceHash() + "-v1");
    assertThat(keys.indexPrefix()).isEqualTo(
            "llmgw:semantic:" + keys.spaceHash() + ":entry:");
    assertThat(keys.schemaKey()).isEqualTo(
            "llmgw:semantic:" + keys.spaceHash() + ":schema");
}

@Test
void rejectsUnhashedNamespaceAndPromptIdentifiers() {
    RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
            "llmgw:semantic", "space-v1");

    assertThatThrownBy(() -> keys.entryKey("tenant-a:model", "prompt"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Redis semantic identifiers must be lowercase SHA-256 hex");
}
```

- [ ] **Step 3: Run tests and verify failure**

Run:

```bash
mvn -Dtest=Float32VectorCodecTest,RedisTagEscaperTest,RedisSemanticCacheKeyFactoryTest test
```

Expected: FAIL，因为三个生产类型尚不存在。

- [ ] **Step 4: Implement the exact primitives**

`Float32VectorCodec`：

```java
public final class Float32VectorCodec {
    private static final int BYTES_PER_FLOAT = Float.BYTES;

    public byte[] encode(float[] vector, int expectedDimensions) {
        Objects.requireNonNull(vector, "vector");
        validateDimensions(vector.length, expectedDimensions);
        ByteBuffer buffer = ByteBuffer
                .allocate(vector.length * BYTES_PER_FLOAT)
                .order(ByteOrder.LITTLE_ENDIAN);
        for (float value : vector) {
            if (!Float.isFinite(value)) {
                throw new IllegalArgumentException("Vector contains a non-finite value");
            }
            buffer.putFloat(value);
        }
        return buffer.array();
    }

    public float[] decode(byte[] bytes, int expectedDimensions) {
        Objects.requireNonNull(bytes, "bytes");
        if (expectedDimensions <= 0 || bytes.length != expectedDimensions * BYTES_PER_FLOAT) {
            throw new IllegalArgumentException("Vector byte length does not match configuration");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        float[] vector = new float[expectedDimensions];
        for (int index = 0; index < expectedDimensions; index++) {
            float value = buffer.getFloat();
            if (!Float.isFinite(value)) {
                throw new IllegalArgumentException("Vector contains a non-finite value");
            }
            vector[index] = value;
        }
        return vector;
    }

    private void validateDimensions(int actual, int expected) {
        if (expected <= 0 || actual != expected) {
            throw new IllegalArgumentException("Vector dimensions do not match configuration");
        }
    }
}
```

`RedisTagEscaper`：

```java
public final class RedisTagEscaper {
    private static final String SPECIAL = ",.<>{}[]\"':;!@#$%^&*()-+=~|/\\ ";

    private RedisTagEscaper() {
    }

    public static String escape(String value) {
        Objects.requireNonNull(value, "value");
        StringBuilder escaped = new StringBuilder(value.length() * 2);
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (SPECIAL.indexOf(current) >= 0) {
                escaped.append('\\');
            }
            escaped.append(current);
        }
        return escaped.toString();
    }
}
```

`RedisSemanticCacheKeyFactory` 使用 SHA-256 的前 16 个十六进制字符作为 Space Hash，完整 Space ID 后续写入 Schema Metadata：

```java
public final class RedisSemanticCacheKeyFactory {
    private static final Pattern SHA_256 = Pattern.compile("[0-9a-f]{64}");

    private final String keyPrefix;
    private final String spaceHash;

    public RedisSemanticCacheKeyFactory(String keyPrefix, String spaceId) {
        if (keyPrefix == null || keyPrefix.isBlank() || spaceId == null || spaceId.isBlank()) {
            throw new IllegalArgumentException("Redis key prefix and embedding space are required");
        }
        this.keyPrefix = keyPrefix.replaceFirst(":+$", "");
        this.spaceHash = sha256(spaceId).substring(0, 16);
    }

    public String spaceHash() {
        return spaceHash;
    }

    public String entryKey(String namespaceHash, String promptHash) {
        requireHash(namespaceHash);
        requireHash(promptHash);
        return indexPrefix() + "{" + namespaceHash + "}:" + promptHash;
    }

    public String namespaceEntriesKey(String namespaceHash) {
        requireHash(namespaceHash);
        return keyPrefix + ":" + spaceHash + ":namespace:{" + namespaceHash + "}:entries";
    }

    public String indexName() {
        return "llmgw-semantic-" + spaceHash + "-v1";
    }

    public String indexPrefix() {
        return keyPrefix + ":" + spaceHash + ":entry:";
    }

    public String schemaKey() {
        return keyPrefix + ":" + spaceHash + ":schema";
    }

    static String sha256(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is not available", error);
        }
    }

    private void requireHash(String value) {
        if (value == null || !SHA_256.matcher(value).matches()) {
            throw new IllegalArgumentException(
                    "Redis semantic identifiers must be lowercase SHA-256 hex");
        }
    }
}
```

- [ ] **Step 5: Run primitive tests**

```bash
mvn -Dtest=Float32VectorCodecTest,RedisTagEscaperTest,RedisSemanticCacheKeyFactoryTest test
```

Expected: PASS。

- [ ] **Step 6: Commit Redis primitives**

```bash
git add src/main/java/com/llmgateway/semantic/redis/Float32VectorCodec.java \
  src/main/java/com/llmgateway/semantic/redis/RedisTagEscaper.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactory.java \
  src/test/java/com/llmgateway/semantic/redis/Float32VectorCodecTest.java \
  src/test/java/com/llmgateway/semantic/redis/RedisTagEscaperTest.java \
  src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheKeyFactoryTest.java
git commit -m "feat: 增加 Redis 向量编码与 Key 契约"
```

---

### Task 2: 增加 Standalone Redis Search 连接生命周期

**Files:**
- Modify: `pom.xml`
- Modify: `src/main/java/com/llmgateway/config/GatewayProperties.java`
- Modify: `src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java`
- Create: `src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/LettuceRedisSearchConnection.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisSearchClientConfigurationTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisStackIntegrationTestSupport.java`

**Interfaces:**
- Consumes: Boot 的 `RedisProperties`、S5A 的 `GatewayProperties.SemanticVectorStore` 与 `ReactiveRedisConnectionFactory`。
- Produces: `Mono<RedisReactiveCommands<byte[], byte[]>> LettuceRedisSearchConnection.commands()` 和条件化 Raw `ReactiveRedisTemplate<byte[], byte[]>`。

- [ ] **Step 1: Add Testcontainers dependency and failing property tests**

在 `pom.xml` 测试依赖区增加：

```xml
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>junit-jupiter</artifactId>
    <scope>test</scope>
</dependency>
```

默认值测试增加：

```java
GatewayProperties.SemanticVectorStore vectorStore = semantic.getVectorStore();
assertThat(vectorStore.getType()).isEqualTo("in-memory");
assertThat(vectorStore.getKeyPrefix()).isEqualTo("llmgw:semantic");
assertThat(vectorStore.isInitializeSchema()).isTrue();
assertThat(vectorStore.getTimeout()).isEqualTo(Duration.ofMillis(200));
```

Validator 测试增加：

```java
@Test
void enabledRedisStackRequiresPositiveTimeoutAndPrefix() {
    GatewayProperties properties = validRedisProperties();
    properties.getCache().getSemantic().getVectorStore().setKeyPrefix(" ");

    assertThatThrownBy(() -> new SemanticCacheConfigurationValidator(properties).validate())
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Semantic Redis key-prefix is required");
}

private GatewayProperties validRedisProperties() {
    GatewayProperties properties = new GatewayProperties();
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    semantic.setEnabled(true);
    semantic.getVectorStore().setType("redis-stack");
    semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
    semantic.getVectorStore().setTimeout(Duration.ofMillis(200));
    return properties;
}
```

- [ ] **Step 2: Run configuration tests and verify failure**

```bash
mvn -Dtest=GatewayPropertiesSemanticCacheTest,SemanticCacheConfigurationValidatorTest test
```

Expected: FAIL，因为 Redis Stack 属性尚不存在。

- [ ] **Step 3: Extend vector-store properties and validation**

`SemanticVectorStore` 完整内容改为：

```java
public static class SemanticVectorStore {
    private String type = "in-memory";
    private String keyPrefix = "llmgw:semantic";
    private boolean initializeSchema = true;
    private Duration timeout = Duration.ofMillis(200);

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getKeyPrefix() {
        return keyPrefix;
    }

    public void setKeyPrefix(String keyPrefix) {
        this.keyPrefix = keyPrefix;
    }

    public boolean isInitializeSchema() {
        return initializeSchema;
    }

    public void setInitializeSchema(boolean initializeSchema) {
        this.initializeSchema = initializeSchema;
    }

    public Duration getTimeout() {
        return timeout;
    }

    public void setTimeout(Duration timeout) {
        this.timeout = timeout;
    }
}
```

在 Validator 的 `validate()` 中加入：

```java
GatewayProperties.SemanticVectorStore vectorStore = semantic.getVectorStore();
require(StringUtils.hasText(vectorStore.getType()), "Semantic vector-store type is required");
require(Set.of("in-memory", "redis-stack").contains(vectorStore.getType()),
        "Unsupported semantic vector-store type: " + vectorStore.getType());
if ("redis-stack".equals(vectorStore.getType())) {
    require(StringUtils.hasText(vectorStore.getKeyPrefix()),
            "Semantic Redis key-prefix is required");
    require(vectorStore.getTimeout() != null
                    && !vectorStore.getTimeout().isZero()
                    && !vectorStore.getTimeout().isNegative(),
            "Semantic Redis timeout must be positive");
}
```

上面的 Allowlist 必须替换 S5A 中只允许 `in-memory` 的等值校验，而不是追加在其后；未知类型继续在启动期失败。

- [ ] **Step 4: Write exact RedisURI unit tests**

```java
@Test
void buildsStandaloneUriWithDatabaseCredentialsAndSsl() {
    RedisProperties redis = new RedisProperties();
    redis.setHost("redis.internal");
    redis.setPort(6380);
    redis.setDatabase(3);
    redis.setUsername("gateway");
    redis.setPassword("test-password");
    redis.getSsl().setEnabled(true);
    redis.setConnectTimeout(Duration.ofSeconds(2));

    RedisURI uri = RedisSearchClientConfiguration.redisUri(redis);

    assertThat(uri.getHost()).isEqualTo("redis.internal");
    assertThat(uri.getPort()).isEqualTo(6380);
    assertThat(uri.getDatabase()).isEqualTo(3);
    assertThat(uri.getUsername()).isEqualTo("gateway");
    assertThat(new String(uri.getPassword())).isEqualTo("test-password");
    assertThat(uri.isSsl()).isTrue();
    assertThat(uri.getTimeout()).isEqualTo(Duration.ofSeconds(2));
}

@Test
void rejectsUnsupportedTopologyAndSslBundle() {
    RedisProperties cluster = new RedisProperties();
    RedisProperties.Cluster clusterProperties = new RedisProperties.Cluster();
    clusterProperties.setNodes(List.of("redis-a:6379", "redis-b:6379"));
    cluster.setCluster(clusterProperties);

    assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(cluster))
            .hasMessage("Semantic Redis Search supports standalone topology only");

    RedisProperties bundledSsl = new RedisProperties();
    bundledSsl.getSsl().setBundle("redis-bundle");
    assertThatThrownBy(() -> RedisSearchClientConfiguration.redisUri(bundledSsl))
            .hasMessage("Semantic Redis Search does not support SSL bundles in S5");
}
```

- [ ] **Step 5: Run RedisURI tests and verify failure**

```bash
mvn -Dtest=RedisSearchClientConfigurationTest test
```

Expected: FAIL，因为 RedisSearch Client 配置尚不存在。

- [ ] **Step 6: Implement lazy, reusable Lettuce connection**

```java
public final class LettuceRedisSearchConnection implements DisposableBean {
    private final RedisClient client;
    private final RedisURI redisUri;
    private volatile StatefulRedisConnection<byte[], byte[]> activeConnection;
    private Mono<StatefulRedisConnection<byte[], byte[]>> connectAttempt;

    public LettuceRedisSearchConnection(RedisURI redisUri) {
        this.redisUri = redisUri;
        this.client = RedisClient.create(redisUri);
        this.client.setOptions(ClientOptions.builder()
                .autoReconnect(true)
                .protocolVersion(ProtocolVersion.RESP2)
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .build());
    }

    public Mono<RedisReactiveCommands<byte[], byte[]>> commands() {
        return Mono.defer(() -> {
            StatefulRedisConnection<byte[], byte[]> current = activeConnection;
            if (current != null && current.isOpen()) {
                return Mono.just(current.reactive());
            }
            return connect().map(StatefulRedisConnection::reactive);
        });
    }

    private synchronized Mono<StatefulRedisConnection<byte[], byte[]>> connect() {
        if (activeConnection != null && activeConnection.isOpen()) {
            return Mono.just(activeConnection);
        }
        if (connectAttempt == null) {
            connectAttempt = Mono
                    .fromCompletionStage(client.connectAsync(ByteArrayCodec.INSTANCE, redisUri))
                    .doOnNext(connection -> activeConnection = connection)
                    .doFinally(signal -> clearConnectAttempt())
                    .cache();
        }
        return connectAttempt;
    }

    private synchronized void clearConnectAttempt() {
        connectAttempt = null;
    }

    @Override
    public void destroy() {
        StatefulRedisConnection<byte[], byte[]> current = activeConnection;
        if (current != null) {
            current.close();
        }
        client.shutdown();
    }
}
```

- [ ] **Step 7: Implement conditional Redis client configuration**

```java
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "gateway.cache.semantic.vector-store",
        name = "type",
        havingValue = "redis-stack")
public class RedisSearchClientConfiguration {

    @Bean
    RedisURI semanticRedisUri(RedisProperties properties) {
        return redisUri(properties);
    }

    @Bean
    LettuceRedisSearchConnection lettuceRedisSearchConnection(RedisURI semanticRedisUri) {
        return new LettuceRedisSearchConnection(semanticRedisUri);
    }

    @Bean
    ReactiveRedisTemplate<byte[], byte[]> semanticRawRedisTemplate(
            ReactiveRedisConnectionFactory connectionFactory) {
        return new ReactiveRedisTemplate<>(
                connectionFactory,
                RedisSerializationContext.raw());
    }

    static RedisURI redisUri(RedisProperties properties) {
        if (properties.getCluster() != null || properties.getSentinel() != null) {
            throw new IllegalStateException(
                    "Semantic Redis Search supports standalone topology only");
        }
        if (StringUtils.hasText(properties.getSsl().getBundle())) {
            throw new IllegalStateException(
                    "Semantic Redis Search does not support SSL bundles in S5");
        }

        Duration timeout = properties.getConnectTimeout() == null
                ? Duration.ofSeconds(2)
                : properties.getConnectTimeout();
        if (StringUtils.hasText(properties.getUrl())) {
            RedisURI uri = RedisURI.create(properties.getUrl());
            uri.setTimeout(timeout);
            return uri;
        }

        RedisURI.Builder builder = RedisURI.Builder
                .redis(properties.getHost(), properties.getPort())
                .withDatabase(properties.getDatabase())
                .withSsl(properties.getSsl().isEnabled())
                .withTimeout(timeout);
        if (StringUtils.hasText(properties.getUsername())) {
            if (!StringUtils.hasText(properties.getPassword())) {
                throw new IllegalStateException("Redis password is required with username");
            }
            builder.withAuthentication(properties.getUsername(), properties.getPassword());
        } else if (StringUtils.hasText(properties.getPassword())) {
            builder.withPassword(properties.getPassword());
        }
        if (StringUtils.hasText(properties.getClientName())) {
            builder.withClientName(properties.getClientName());
        }
        return builder.build();
    }
}
```

- [ ] **Step 8: Add fixed Testcontainers support**

```java
@Testcontainers(disabledWithoutDocker = true)
abstract class RedisStackIntegrationTestSupport {
    static final DockerImageName IMAGE = DockerImageName.parse(
            "redis/redis-stack-server:7.4.0-v8");

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(IMAGE)
            .withExposedPorts(6379);

    protected RedisURI redisUri() {
        return RedisURI.Builder
                .redis(REDIS.getHost(), REDIS.getMappedPort(6379))
                .withTimeout(Duration.ofSeconds(2))
                .build();
    }
}
```

- [ ] **Step 9: Run configuration tests**

```bash
mvn -Dtest=GatewayPropertiesSemanticCacheTest,SemanticCacheConfigurationValidatorTest,RedisSearchClientConfigurationTest test
```

Expected: PASS。

- [ ] **Step 10: Commit connection lifecycle**

```bash
git add pom.xml \
  src/main/java/com/llmgateway/config/GatewayProperties.java \
  src/main/java/com/llmgateway/config/SemanticCacheConfigurationValidator.java \
  src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java \
  src/main/java/com/llmgateway/semantic/redis/LettuceRedisSearchConnection.java \
  src/test/java/com/llmgateway/semantic/redis/RedisSearchClientConfigurationTest.java \
  src/test/java/com/llmgateway/semantic/redis/RedisStackIntegrationTestSupport.java \
  src/test/java/com/llmgateway/config/GatewayPropertiesSemanticCacheTest.java \
  src/test/java/com/llmgateway/config/SemanticCacheConfigurationValidatorTest.java
git commit -m "feat: 增加 Redis Search 连接生命周期"
```

---

### Task 3: 实现三命令 Reactive Search 协议层

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchCommand.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchFailure.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchException.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchHit.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchResult.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchResponseParser.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSearchReactiveCommands.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisSearchResponseParserTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisSearchReactiveCommandsIntegrationTest.java`

**Interfaces:**
- Consumes: `LettuceRedisSearchConnection` 与 `List<byte[]>` 命令参数。
- Produces: `Mono<String> executeStatus(RedisSearchCommand command, List<byte[]> arguments)`、`Mono<List<Object>> executeMulti(RedisSearchCommand command, List<byte[]> arguments)` 和 `RedisSearchResult parseSearch(List<Object> response)`。

- [ ] **Step 1: Write failing RESP parser tests**

```java
@Test
void parsesSearchTotalKeysAndBinaryFields() {
    List<Object> response = List.of(
            1L,
            bytes("entry-key"),
            List.of(
                    bytes("response"), bytes("{\"answer\":\"cached\"}"),
                    bytes("vector_distance"), bytes("0.125")));

    RedisSearchResult result = new RedisSearchResponseParser().parseSearch(response);

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.hits()).hasSize(1);
    assertThat(result.hits().getFirst().key()).containsExactly(bytes("entry-key"));
    assertThat(result.hits().getFirst().fields().get("vector_distance"))
            .containsExactly(bytes("0.125"));
}

@Test
void rejectsOddOrMalformedSearchReplies() {
    RedisSearchResponseParser parser = new RedisSearchResponseParser();

    assertThatThrownBy(() -> parser.parseSearch(List.of(1L, bytes("key"))))
            .isInstanceOf(RedisSearchException.class)
            .extracting(error -> ((RedisSearchException) error).failure())
            .isEqualTo(RedisSearchFailure.PROTOCOL);
}

private byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
}
```

- [ ] **Step 2: Run parser test and verify failure**

```bash
mvn -Dtest=RedisSearchResponseParserTest test
```

Expected: FAIL，因为协议类型尚不存在。

- [ ] **Step 3: Add command and safe error contracts**

```java
public enum RedisSearchCommand implements ProtocolKeyword {
    FT_CREATE("FT.CREATE"),
    FT_INFO("FT.INFO"),
    FT_SEARCH("FT.SEARCH");

    private final byte[] bytes;

    RedisSearchCommand(String command) {
        this.bytes = command.getBytes(StandardCharsets.US_ASCII);
    }

    @Override
    public byte[] getBytes() {
        return bytes.clone();
    }
}

public enum RedisSearchFailure {
    INDEX_NOT_FOUND,
    INDEX_ALREADY_EXISTS,
    COMMAND,
    PROTOCOL
}

public final class RedisSearchException extends RuntimeException {
    private final RedisSearchCommand command;
    private final RedisSearchFailure failure;

    public RedisSearchException(
            RedisSearchCommand command,
            RedisSearchFailure failure,
            Throwable cause) {
        super("Redis Search " + command.name() + " failed: " + failure.name(), cause);
        this.command = command;
        this.failure = failure;
    }

    public RedisSearchCommand command() {
        return command;
    }

    public RedisSearchFailure failure() {
        return failure;
    }
}
```

`RedisSearchHit` 与 `RedisSearchResult` 防御性复制二进制字段：

```java
public record RedisSearchHit(byte[] key, Map<String, byte[]> fields) {
    public RedisSearchHit {
        key = key.clone();
        Map<String, byte[]> copy = new LinkedHashMap<>();
        fields.forEach((name, value) -> copy.put(name, value.clone()));
        fields = Collections.unmodifiableMap(copy);
    }

    @Override
    public byte[] key() {
        return key.clone();
    }

    @Override
    public Map<String, byte[]> fields() {
        Map<String, byte[]> copy = new LinkedHashMap<>();
        fields.forEach((name, value) -> copy.put(name, value.clone()));
        return Collections.unmodifiableMap(copy);
    }
}

public record RedisSearchResult(long total, List<RedisSearchHit> hits) {
    public RedisSearchResult {
        hits = List.copyOf(hits);
    }
}
```

- [ ] **Step 4: Implement strict RESP2 search parser**

```java
public final class RedisSearchResponseParser {
    public RedisSearchResult parseSearch(List<Object> response) {
        if (response == null || response.isEmpty() || !(response.getFirst() instanceof Number total)) {
            throw protocol();
        }
        if ((response.size() - 1) % 2 != 0) {
            throw protocol();
        }

        List<RedisSearchHit> hits = new ArrayList<>();
        for (int index = 1; index < response.size(); index += 2) {
            byte[] key = bytes(response.get(index));
            if (!(response.get(index + 1) instanceof List<?> rawFields)
                    || rawFields.size() % 2 != 0) {
                throw protocol();
            }
            Map<String, byte[]> fields = new LinkedHashMap<>();
            for (int fieldIndex = 0; fieldIndex < rawFields.size(); fieldIndex += 2) {
                String name = new String(bytes(rawFields.get(fieldIndex)), StandardCharsets.UTF_8);
                fields.put(name, bytes(rawFields.get(fieldIndex + 1)));
            }
            hits.add(new RedisSearchHit(key, fields));
        }
        return new RedisSearchResult(total.longValue(), hits);
    }

    private byte[] bytes(Object value) {
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (value instanceof String string) {
            return string.getBytes(StandardCharsets.UTF_8);
        }
        throw protocol();
    }

    private RedisSearchException protocol() {
        return new RedisSearchException(
                RedisSearchCommand.FT_SEARCH,
                RedisSearchFailure.PROTOCOL,
                null);
    }
}
```

- [ ] **Step 5: Implement Lettuce dispatch without logging arguments**

```java
public final class RedisSearchReactiveCommands {
    private static final ByteArrayCodec CODEC = ByteArrayCodec.INSTANCE;

    private final LettuceRedisSearchConnection connection;

    public RedisSearchReactiveCommands(LettuceRedisSearchConnection connection) {
        this.connection = connection;
    }

    public Mono<String> executeStatus(
            RedisSearchCommand command,
            List<byte[]> arguments) {
        return connection.commands()
                .flatMapMany(commands -> commands.dispatch(
                        command,
                        new StatusOutput<>(CODEC),
                        args(arguments)))
                .single()
                .onErrorMap(error -> map(command, error));
    }

    public Mono<List<Object>> executeMulti(
            RedisSearchCommand command,
            List<byte[]> arguments) {
        return connection.commands()
                .flatMapMany(commands -> commands.dispatch(
                        command,
                        new NestedMultiOutput<>(CODEC),
                        args(arguments)))
                .single()
                .cast(List.class)
                .map(list -> (List<Object>) list)
                .onErrorMap(error -> map(command, error));
    }

    private CommandArgs<byte[], byte[]> args(List<byte[]> values) {
        CommandArgs<byte[], byte[]> args = new CommandArgs<>(CODEC);
        values.forEach(args::add);
        return args;
    }

    private Throwable map(RedisSearchCommand command, Throwable error) {
        if (error instanceof RedisSearchException) {
            return error;
        }
        String message = error.getMessage() == null
                ? ""
                : error.getMessage().toLowerCase(Locale.ROOT);
        RedisSearchFailure failure;
        if (message.contains("unknown index name") || message.contains("no such index")) {
            failure = RedisSearchFailure.INDEX_NOT_FOUND;
        } else if (message.contains("index already exists")) {
            failure = RedisSearchFailure.INDEX_ALREADY_EXISTS;
        } else {
            failure = RedisSearchFailure.COMMAND;
        }
        return new RedisSearchException(command, failure, error);
    }
}
```

在 `RedisSearchClientConfiguration` 增加：

```java
@Bean
RedisSearchReactiveCommands redisSearchReactiveCommands(
        LettuceRedisSearchConnection connection) {
    return new RedisSearchReactiveCommands(connection);
}
```

- [ ] **Step 6: Write command integration test against the fixed image**

```java
class RedisSearchReactiveCommandsIntegrationTest extends RedisStackIntegrationTestSupport {
    private LettuceRedisSearchConnection connection;
    private RedisSearchReactiveCommands commands;

    @BeforeEach
    void setUp() {
        connection = new LettuceRedisSearchConnection(redisUri());
        commands = new RedisSearchReactiveCommands(connection);
    }

    @AfterEach
    void tearDown() {
        connection.destroy();
    }

    @Test
    void createsAndInspectsAHashIndex() {
        String index = "protocol-test-" + UUID.randomUUID();
        List<byte[]> create = ascii(
                index, "ON", "HASH", "PREFIX", "1", index + ":",
                "SCHEMA", "namespace_hash", "TAG");

        StepVerifier.create(commands.executeStatus(RedisSearchCommand.FT_CREATE, create))
                .expectNext("OK")
                .verifyComplete();

        StepVerifier.create(commands.executeMulti(
                        RedisSearchCommand.FT_INFO,
                        ascii(index)))
                .assertNext(info -> assertThat(info).isNotEmpty())
                .verifyComplete();
    }

    private List<byte[]> ascii(String... values) {
        return Arrays.stream(values)
                .map(value -> value.getBytes(StandardCharsets.UTF_8))
                .toList();
    }
}
```

- [ ] **Step 7: Run protocol tests**

```bash
mvn -Dtest=RedisSearchResponseParserTest,RedisSearchReactiveCommandsIntegrationTest test
```

Expected: Parser PASS；Docker 可用时集成测试 PASS，Docker 不可用时由 `disabledWithoutDocker=true` 明确 SKIP。

- [ ] **Step 8: Commit command protocol**

```bash
git add src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchCommand.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchFailure.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchException.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchHit.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchResult.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchResponseParser.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSearchReactiveCommands.java \
  src/test/java/com/llmgateway/semantic/redis/RedisSearchResponseParserTest.java \
  src/test/java/com/llmgateway/semantic/redis/RedisSearchReactiveCommandsIntegrationTest.java
git commit -m "feat: 封装 Redis Search Reactive 命令"
```

---

### Task 4: 管理 HNSW Schema 与就绪状态

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisVectorSchema.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisIndexAttribute.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisIndexInfo.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisIndexInfoParser.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSchemaMismatchException.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexManager.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexInitializer.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisIndexInfoParserTest.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisVectorIndexManagerIntegrationTest.java`

**Interfaces:**
- Consumes: `RedisSearchReactiveCommands`、`ReactiveStringRedisTemplate`、`SemanticDependencyGuard`、Embedding Space/Dimensions 与 Vector Store 配置。
- Produces: `Mono<Void> RedisVectorIndexManager.ensureReady()`、`boolean isReady()` 和严格的 Schema Fingerprint Gate。

- [ ] **Step 1: Write failing FT.INFO parser test**

```java
@Test
void parsesHashPrefixAndVectorAttributes() {
    List<Object> response = List.of(
            bytes("index_name"), bytes("idx"),
            bytes("index_definition"), List.of(
                    bytes("key_type"), bytes("HASH"),
                    bytes("prefixes"), List.of(bytes("llmgw:semantic:abc:entry:"))),
            bytes("attributes"), List.of(
                    List.of(bytes("identifier"), bytes("namespace_hash"),
                            bytes("attribute"), bytes("namespace_hash"),
                            bytes("type"), bytes("TAG")),
                    List.of(bytes("identifier"), bytes("vector"),
                            bytes("attribute"), bytes("vector"),
                            bytes("type"), bytes("VECTOR"),
                            bytes("algorithm"), bytes("HNSW"),
                            bytes("data_type"), bytes("FLOAT32"),
                            bytes("dim"), 1024L,
                            bytes("distance_metric"), bytes("COSINE"))),
            bytes("num_docs"), bytes("0"));

    RedisIndexInfo info = new RedisIndexInfoParser().parse(response);

    assertThat(info.keyType()).isEqualTo("HASH");
    assertThat(info.prefixes()).containsExactly("llmgw:semantic:abc:entry:");
    assertThat(info.numDocs()).isZero();
    assertThat(info.attributes().get("vector"))
            .extracting(
                    RedisIndexAttribute::type,
                    RedisIndexAttribute::algorithm,
                    RedisIndexAttribute::dataType,
                    RedisIndexAttribute::dimensions,
                    RedisIndexAttribute::distanceMetric)
            .containsExactly("VECTOR", "HNSW", "FLOAT32", 1024, "COSINE");
}

private byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
}
```

- [ ] **Step 2: Write failing manager integration tests**

测试类使用以下完整夹具；同一个 `spaceId` 保证不同维度会命中同一个索引名，从而真实触发结构冲突：

```java
private LettuceConnectionFactory springConnectionFactory;
private ReactiveStringRedisTemplate stringRedisTemplate;
private LettuceRedisSearchConnection searchConnection;
private RedisSearchReactiveCommands commands;
private String spaceId;

@BeforeEach
void setUp() {
    springConnectionFactory = new LettuceConnectionFactory(
            REDIS.getHost(), REDIS.getMappedPort(6379));
    springConnectionFactory.afterPropertiesSet();
    springConnectionFactory.start();
    stringRedisTemplate = new ReactiveStringRedisTemplate(springConnectionFactory);

    ReactiveRedisConnection redisConnection = springConnectionFactory.getReactiveConnection();
    redisConnection.serverCommands().flushDb().block();
    redisConnection.closeLater().block();

    searchConnection = new LettuceRedisSearchConnection(redisUri());
    commands = new RedisSearchReactiveCommands(searchConnection);
    spaceId = "index-manager-" + UUID.randomUUID();
}

@AfterEach
void tearDown() {
    searchConnection.destroy();
    springConnectionFactory.destroy();
}

private RedisVectorSchema schema(int dimensions, boolean initializeSchema) {
    GatewayProperties properties = new GatewayProperties();
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    semantic.getEmbedding().setSpaceId(spaceId);
    semantic.getEmbedding().setDimensions(dimensions);
    semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
    semantic.getVectorStore().setInitializeSchema(initializeSchema);
    return RedisVectorSchema.from(semantic);
}

private RedisVectorIndexManager manager(RedisVectorSchema schema) {
    return new RedisVectorIndexManager(
            schema,
            commands,
            new RedisIndexInfoParser(),
            stringRedisTemplate,
            new SimpleMeterRegistry());
}
```

覆盖首次创建、重复初始化、并发初始化和维度冲突：

```java
@Test
void initializesIdempotentlyAndUsesOneSchema() {
    RedisVectorIndexManager manager = manager(schema(4, true));

    StepVerifier.create(Flux.range(0, 8)
                    .flatMap(ignored -> manager.ensureReady())
                    .then())
            .verifyComplete();

    assertThat(manager.isReady()).isTrue();
    assertThat(stringRedisTemplate.opsForHash()
            .get(manager.schema().metadataKey(), "fingerprint").block())
            .isEqualTo(manager.schema().fingerprint());
}

@Test
void rejectsAnExistingIndexWithDifferentDimensions() {
    RedisVectorIndexManager fourDimensions = manager(schema(4, true));
    fourDimensions.ensureReady().block();

    RedisVectorIndexManager eightDimensions = manager(schema(8, true));

    StepVerifier.create(eightDimensions.ensureReady())
            .expectError(RedisSchemaMismatchException.class)
            .verify();
}

@Test
void rejectsMismatchedFingerprintAndMissingIndexWhenCreationIsDisabled() {
    RedisVectorIndexManager manager = manager(schema(4, true));
    manager.ensureReady().block();
    stringRedisTemplate.opsForHash()
            .put(manager.schema().metadataKey(), "fingerprint", "wrong")
            .block();

    StepVerifier.create(manager(schema(4, true)).ensureReady())
            .expectError(RedisSchemaMismatchException.class)
            .verify();

    spaceId = "missing-index-" + UUID.randomUUID();
    StepVerifier.create(manager(schema(4, false)).ensureReady())
            .expectError(RedisSchemaMismatchException.class)
            .verify();
}
```

- [ ] **Step 3: Run tests and verify failure**

```bash
mvn -Dtest=RedisIndexInfoParserTest,RedisVectorIndexManagerIntegrationTest test
```

Expected: FAIL，因为 Schema、Parser 与 Manager 尚不存在。

- [ ] **Step 4: Implement normalized index records and parser**

```java
public record RedisIndexAttribute(
        String name,
        String type,
        String algorithm,
        String dataType,
        Integer dimensions,
        String distanceMetric) {
}

public record RedisIndexInfo(
        String keyType,
        List<String> prefixes,
        Map<String, RedisIndexAttribute> attributes,
        long numDocs) {
    public RedisIndexInfo {
        prefixes = List.copyOf(prefixes);
        attributes = Map.copyOf(attributes);
    }
}
```

`RedisIndexInfoParser` 先把交替数组转为 Map，再解析 `index_definition` 和 `attributes`；所有 byte[] 以 UTF-8 解码，数字支持 `Number` 或 ASCII：

```java
public RedisIndexInfo parse(List<Object> response) {
    Map<String, Object> root = pairs(response);
    Map<String, Object> definition = pairs(list(root.get("index_definition")));
    String keyType = text(definition.get("key_type")).toUpperCase(Locale.ROOT);
    List<String> prefixes = list(definition.get("prefixes")).stream()
            .map(this::text)
            .toList();

    Map<String, RedisIndexAttribute> attributes = new LinkedHashMap<>();
    for (Object rawAttribute : list(root.get("attributes"))) {
        Map<String, Object> values = pairs(list(rawAttribute));
        String name = text(values.get("attribute"));
        attributes.put(name, new RedisIndexAttribute(
                name,
                optionalText(values.get("type")),
                optionalText(values.get("algorithm")),
                optionalText(values.get("data_type")),
                optionalInt(values.get("dim")),
                optionalText(values.get("distance_metric"))));
    }
    long numDocs = Long.parseLong(text(root.get("num_docs")));
    return new RedisIndexInfo(keyType, prefixes, attributes, numDocs);
}

private Map<String, Object> pairs(List<?> values) {
    if (values.size() % 2 != 0) {
        throw protocol(null);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    for (int index = 0; index < values.size(); index += 2) {
        result.put(text(values.get(index)).toLowerCase(Locale.ROOT), values.get(index + 1));
    }
    return result;
}

private List<?> list(Object value) {
    if (value instanceof List<?> list) {
        return list;
    }
    throw protocol(null);
}

private String text(Object value) {
    if (value instanceof byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }
    if (value instanceof String string) {
        return string;
    }
    if (value instanceof Number number) {
        return number.toString();
    }
    throw protocol(null);
}

private String optionalText(Object value) {
    return value == null ? null : text(value).toUpperCase(Locale.ROOT);
}

private Integer optionalInt(Object value) {
    if (value == null) {
        return null;
    }
    try {
        return Integer.valueOf(text(value));
    } catch (NumberFormatException error) {
        throw protocol(error);
    }
}

private RedisSearchException protocol(Throwable cause) {
    return new RedisSearchException(
            RedisSearchCommand.FT_INFO,
            RedisSearchFailure.PROTOCOL,
            cause);
}
```

- [ ] **Step 5: Implement deterministic schema and fingerprint**

```java
public record RedisVectorSchema(
        String spaceId,
        String spaceHash,
        String indexName,
        String indexPrefix,
        String metadataKey,
        int dimensions,
        boolean initializeSchema,
        String fingerprint) {

    public static RedisVectorSchema from(GatewayProperties.Semantic semantic) {
        RedisSemanticCacheKeyFactory keys = new RedisSemanticCacheKeyFactory(
                semantic.getVectorStore().getKeyPrefix(),
                semantic.getEmbedding().getSpaceId());
        int dimensions = semantic.getEmbedding().getDimensions();
        String canonical = String.join("\n",
                "schema-version=1",
                "on=HASH",
                "prefix=" + keys.indexPrefix(),
                "namespace_hash=TAG",
                "renderer_version=TAG",
                "embedding_space=TAG",
                "vector=HNSW,FLOAT32," + dimensions + ",COSINE");
        return new RedisVectorSchema(
                semantic.getEmbedding().getSpaceId(),
                keys.spaceHash(),
                keys.indexName(),
                keys.indexPrefix(),
                keys.schemaKey(),
                dimensions,
                semantic.getVectorStore().isInitializeSchema(),
                RedisSemanticCacheKeyFactory.sha256(canonical));
    }
}
```

`RedisSchemaMismatchException` 只接受固定诊断消息：

```java
public final class RedisSchemaMismatchException extends RuntimeException {
    public RedisSchemaMismatchException(String message) {
        super(message);
    }
}
```

- [ ] **Step 6: Implement single-flight create, validate, and metadata gate**

`FT.CREATE` 参数必须精确为：

```java
private List<byte[]> createArguments() {
    return ascii(
            schema.indexName(),
            "ON", "HASH",
            "PREFIX", "1", schema.indexPrefix(),
            "SCHEMA",
            "namespace_hash", "TAG",
            "renderer_version", "TAG",
            "embedding_space", "TAG",
            "vector", "VECTOR", "HNSW", "6",
            "TYPE", "FLOAT32",
            "DIM", Integer.toString(schema.dimensions()),
            "DISTANCE_METRIC", "COSINE");
}
```

Manager 的并发入口：

```java
public final class RedisVectorIndexManager {
    private final RedisVectorSchema schema;
    private final RedisSearchReactiveCommands commands;
    private final RedisIndexInfoParser infoParser;
    private final ReactiveHashOperations<String, String, String> metadata;
    private final AtomicBoolean ready = new AtomicBoolean();
    private final AtomicLong indexedDocuments = new AtomicLong();
    private Mono<Void> inFlight;

    public RedisVectorIndexManager(
            RedisVectorSchema schema,
            RedisSearchReactiveCommands commands,
            RedisIndexInfoParser infoParser,
            ReactiveStringRedisTemplate redisTemplate,
            MeterRegistry meterRegistry) {
        this.schema = schema;
        this.commands = commands;
        this.infoParser = infoParser;
        this.metadata = redisTemplate.opsForHash();
        Gauge.builder(
                        "gateway.semantic.index.ready",
                        ready,
                        state -> state.get() ? 1.0 : 0.0)
                .tag("space", schema.spaceHash())
                .register(meterRegistry);
        Gauge.builder(
                        "gateway.semantic.index.documents",
                        indexedDocuments,
                        AtomicLong::doubleValue)
                .tag("space", schema.spaceHash())
                .register(meterRegistry);
    }

public Mono<Void> ensureReady() {
    if (ready.get()) {
        return Mono.empty();
    }
    return initializationAttempt();
}

private synchronized Mono<Void> initializationAttempt() {
    if (ready.get()) {
        return Mono.empty();
    }
    if (inFlight == null) {
        inFlight = inspectOrCreate()
                .flatMap(this::validateStructure)
                .then(validateMetadata())
                .doOnSuccess(ignored -> ready.set(true))
                .doOnError(error -> ready.set(false))
                .doFinally(signal -> clearInFlight())
                .cache();
    }
    return inFlight;
}

private Mono<RedisIndexInfo> inspectOrCreate() {
    return info().onErrorResume(this::isIndexMissing, error -> {
        if (!schema.initializeSchema()) {
            return Mono.error(new RedisSchemaMismatchException(
                    "Redis semantic index is missing and initialization is disabled"));
        }
        return commands.executeStatus(RedisSearchCommand.FT_CREATE, createArguments())
                .onErrorResume(this::isIndexAlreadyExists, ignored -> Mono.empty())
                .then(info());
    });
}
```

其余 Manager 方法使用以下精确实现；任何差异只指出字段名，不打印完整 FT.INFO：

```java
public RedisVectorSchema schema() {
    return schema;
}

public boolean isReady() {
    return ready.get();
}

public void markNotReady() {
    ready.set(false);
    indexedDocuments.set(0);
}

private Mono<RedisIndexInfo> info() {
    return commands.executeMulti(
                    RedisSearchCommand.FT_INFO,
                    ascii(schema.indexName()))
            .map(infoParser::parse)
            .doOnNext(info -> indexedDocuments.set(info.numDocs()));
}

public Mono<Void> refreshDocumentCount() {
    return info().then();
}

private Mono<RedisIndexInfo> validateStructure(RedisIndexInfo info) {
    require("HASH".equalsIgnoreCase(info.keyType()), "key_type");
    require(info.prefixes().equals(List.of(schema.indexPrefix())), "prefixes");
    requireTag(info, "namespace_hash");
    requireTag(info, "renderer_version");
    requireTag(info, "embedding_space");

    RedisIndexAttribute vector = info.attributes().get("vector");
    require(vector != null, "vector");
    require("VECTOR".equalsIgnoreCase(vector.type()), "vector.type");
    require("HNSW".equalsIgnoreCase(vector.algorithm()), "vector.algorithm");
    require("FLOAT32".equalsIgnoreCase(vector.dataType()), "vector.data_type");
    require(Objects.equals(schema.dimensions(), vector.dimensions()), "vector.dim");
    require("COSINE".equalsIgnoreCase(vector.distanceMetric()),
            "vector.distance_metric");
    return Mono.just(info);
}

private void requireTag(RedisIndexInfo info, String field) {
    RedisIndexAttribute attribute = info.attributes().get(field);
    require(attribute != null && "TAG".equalsIgnoreCase(attribute.type()), field);
}

private void require(boolean condition, String field) {
    if (!condition) {
        throw new RedisSchemaMismatchException(
                "Redis semantic schema mismatch: " + field);
    }
}

private boolean isIndexMissing(Throwable error) {
    return error instanceof RedisSearchException exception
            && exception.failure() == RedisSearchFailure.INDEX_NOT_FOUND;
}

private boolean isIndexAlreadyExists(Throwable error) {
    return error instanceof RedisSearchException exception
            && exception.failure() == RedisSearchFailure.INDEX_ALREADY_EXISTS;
}

private synchronized void clearInFlight() {
    inFlight = null;
}

private List<byte[]> ascii(String... values) {
    return Arrays.stream(values)
            .map(value -> value.getBytes(StandardCharsets.UTF_8))
            .toList();
}
```

Metadata 只保存固定字段：

```java
private Map<String, String> expectedMetadata() {
    return Map.of(
            "space_id", schema.spaceId(),
            "dimensions", Integer.toString(schema.dimensions()),
            "distance_metric", "COSINE",
            "field_version", "1",
            "fingerprint", schema.fingerprint());
}

private Mono<Void> validateMetadata() {
    return metadata.entries(schema.metadataKey())
            .collectMap(entry -> String.valueOf(entry.getKey()),
                    entry -> String.valueOf(entry.getValue()))
            .flatMap(existing -> {
                if (existing.isEmpty()) {
                    return metadata.putAll(schema.metadataKey(), expectedMetadata())
                            .then();
                }
                if (!existing.equals(expectedMetadata())) {
                    return Mono.error(new RedisSchemaMismatchException(
                            "Redis semantic schema fingerprint does not match configuration"));
                }
                return Mono.empty();
            });
}
```

构造器注册 `gateway.semantic.index.ready` Gauge，`space` 标签值固定取 `schema.spaceHash()`，数值只输出 `0/1`。

- [ ] **Step 7: Implement startup degradation boundary**

```java
@Component
@ConditionalOnProperty(
        prefix = "gateway.cache.semantic.vector-store",
        name = "type",
        havingValue = "redis-stack")
public final class RedisVectorIndexInitializer implements ApplicationRunner {
    private static final Logger log = LoggerFactory.getLogger(
            RedisVectorIndexInitializer.class);

    private final RedisVectorIndexManager manager;
    private final SemanticDependencyGuard guard;
    private final Duration timeout;

    public RedisVectorIndexInitializer(
            RedisVectorIndexManager manager,
            SemanticDependencyGuard guard,
            GatewayProperties properties) {
        this.manager = manager;
        this.guard = guard;
        this.timeout = properties.getCache().getSemantic().getVectorStore().getTimeout();
    }

    @Override
    public void run(ApplicationArguments arguments) {
        try {
            guard.execute(
                            SemanticDependency.VECTOR_STORE,
                            timeout,
                            manager::ensureReady)
                    .block(timeout.plusSeconds(1));
        } catch (RuntimeException error) {
            Throwable unwrapped = Exceptions.unwrap(error);
            if (unwrapped instanceof RedisSchemaMismatchException mismatch) {
                throw mismatch;
            }
            log.warn("semantic_index_initialization dependency=vector_store outcome=unavailable");
        }
    }
}
```

连接/超时错误只记录固定日志并降级启动；Schema Mismatch 原样抛出使生产 Profile 失败。

- [ ] **Step 8: Run index tests**

```bash
mvn -Dtest=RedisIndexInfoParserTest,RedisVectorIndexManagerIntegrationTest test
```

Expected: Unit Test PASS；Docker 可用时首次、幂等、并发与冲突测试 PASS，否则集成测试 SKIP。

- [ ] **Step 9: Commit schema lifecycle**

```bash
git add src/main/java/com/llmgateway/semantic/redis/RedisVectorSchema.java \
  src/main/java/com/llmgateway/semantic/redis/RedisIndexAttribute.java \
  src/main/java/com/llmgateway/semantic/redis/RedisIndexInfo.java \
  src/main/java/com/llmgateway/semantic/redis/RedisIndexInfoParser.java \
  src/main/java/com/llmgateway/semantic/redis/RedisSchemaMismatchException.java \
  src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexManager.java \
  src/main/java/com/llmgateway/semantic/redis/RedisVectorIndexInitializer.java \
  src/test/java/com/llmgateway/semantic/redis/RedisIndexInfoParserTest.java \
  src/test/java/com/llmgateway/semantic/redis/RedisVectorIndexManagerIntegrationTest.java
git commit -m "feat: 管理 Redis HNSW 索引生命周期"
```

---

### Task 5: 实现 Hash、TTL 与容量原子写入

**Files:**
- Create: `src/main/resources/redis/semantic_cache_upsert.lua`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriter.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriterIntegrationTest.java`

**Interfaces:**
- Consumes: `SemanticCacheEntry`、`RedisVectorSchema`、`RedisSemanticCacheKeyFactory`、Raw `ReactiveRedisTemplate<byte[], byte[]>`、Jackson 和 `Float32VectorCodec`。
- Produces: `Mono<Long> RedisSemanticCacheWriter.upsert(SemanticCacheEntry entry)`，返回本次容量清理删除数。

- [ ] **Step 1: Write failing integration tests for binary data, replacement, TTL, and capacity**

测试夹具完整定义为：

```java
private static final Instant NOW = Instant.parse("2026-07-11T08:00:00Z");
private static final String SPACE = "writer-space-v1";
private static final String NS = RedisSemanticCacheKeyFactory.sha256("tenant-a:deepseek-chat");

private LettuceConnectionFactory connectionFactory;
private ReactiveRedisTemplate<byte[], byte[]> rawTemplate;
private RedisSemanticCacheKeyFactory keys;
private RedisVectorSchema schema;
private RedisSemanticCacheWriter writer;

@BeforeEach
void setUp() {
    connectionFactory = new LettuceConnectionFactory(
            REDIS.getHost(), REDIS.getMappedPort(6379));
    connectionFactory.afterPropertiesSet();
    connectionFactory.start();
    rawTemplate = new ReactiveRedisTemplate<>(
            connectionFactory,
            RedisSerializationContext.raw());
    ReactiveRedisConnection connection = connectionFactory.getReactiveConnection();
    connection.serverCommands().flushDb().block();
    connection.closeLater().block();

    GatewayProperties properties = new GatewayProperties();
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    semantic.getEmbedding().setSpaceId(SPACE);
    semantic.getEmbedding().setDimensions(4);
    semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
    schema = RedisVectorSchema.from(semantic);
    keys = new RedisSemanticCacheKeyFactory("llmgw:semantic", SPACE);
    writer = writer(Duration.ofMinutes(30), 10);
}

@AfterEach
void tearDown() {
    connectionFactory.destroy();
}

private RedisSemanticCacheWriter writer(Duration ttl, int capacity) {
    return new RedisSemanticCacheWriter(
            rawTemplate,
            new ObjectMapper(),
            new Float32VectorCodec(),
            keys,
            schema,
            ttl,
            capacity);
}

private RedisSemanticCacheWriter writerWithCapacity(int capacity) {
    return writer(Duration.ofMinutes(30), capacity);
}

private SemanticCacheEntry entry(
        String namespaceHash,
        String promptHash,
        Instant createdAt,
        int dimensions) {
    float[] vector = new float[dimensions];
    vector[0] = 1.0f;
    return new SemanticCacheEntry(
            promptHash,
            "tenant-a:deepseek-chat",
            namespaceHash,
            promptHash,
            CanonicalPromptRenderer.VERSION,
            SPACE,
            vector,
            Map.of("answer", promptHash),
            createdAt,
            createdAt.plus(Duration.ofMinutes(30)));
}

private String hash(String value) {
    return RedisSemanticCacheKeyFactory.sha256(value);
}

private byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
}

private String utf8(byte[] value) {
    return new String(value, StandardCharsets.UTF_8);
}

private byte[] binaryField(Map<byte[], byte[]> fields, String name) {
    return fields.entrySet().stream()
            .filter(entry -> utf8(entry.getKey()).equals(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElseThrow();
}

private String utf8Field(Map<byte[], byte[]> fields, String name) {
    return utf8(binaryField(fields, name));
}
```

```java
@Test
void writesOnlyHashedMetadataAndBinaryPayload() {
    SemanticCacheEntry entry = entry("a".repeat(64), "b".repeat(64), NOW, 4);

    StepVerifier.create(writer.upsert(entry))
            .expectNext(0L)
            .verifyComplete();

    byte[] key = bytes(keys.entryKey(entry.namespaceHash(), entry.promptHash()));
    Map<byte[], byte[]> fields = rawTemplate.opsForHash().entries(key)
            .collectMap(Map.Entry::getKey, Map.Entry::getValue)
            .block();
    assertThat(utf8Field(fields, "namespace_hash")).isEqualTo(entry.namespaceHash());
    assertThat(utf8Field(fields, "prompt_hash")).isEqualTo(entry.promptHash());
    assertThat(binaryField(fields, "vector")).hasSize(4 * Float.BYTES);
    assertThat(fields.keySet()).extracting(this::utf8)
            .doesNotContain("prompt", "normalized_prompt", "tenant", "model");
}

@Test
void replacesSamePromptAndEvictsOldestBeyondCapacity() {
    writerWithCapacity(2).upsert(entry(NS, hash("one"), NOW, 4)).block();
    writerWithCapacity(2).upsert(entry(NS, hash("two"), NOW.plusMillis(1), 4)).block();
    long evicted = writerWithCapacity(2)
            .upsert(entry(NS, hash("three"), NOW.plusMillis(2), 4)).block();

    assertThat(evicted).isEqualTo(1);
    assertThat(rawTemplate.hasKey(bytes(keys.entryKey(NS, hash("one")))).block()).isFalse();
    assertThat(rawTemplate.hasKey(bytes(keys.entryKey(NS, hash("two")))).block()).isTrue();
    assertThat(rawTemplate.hasKey(bytes(keys.entryKey(NS, hash("three")))).block()).isTrue();
}

@Test
void entryExpiresAndCapacityKeyLivesLonger() {
    RedisSemanticCacheWriter shortTtlWriter = writer(Duration.ofMillis(200), 10);
    SemanticCacheEntry entry = entry(NS, hash("ttl"), NOW, 4);
    shortTtlWriter.upsert(entry).block();

    byte[] entryKey = bytes(keys.entryKey(NS, hash("ttl")));
    byte[] capacityKey = bytes(keys.namespaceEntriesKey(NS));
    Duration entryTtl = rawTemplate.getExpire(entryKey).block();
    Duration capacityTtl = rawTemplate.getExpire(capacityKey).block();

    assertThat(entryTtl).isPositive();
    assertThat(capacityTtl).isGreaterThan(entryTtl);

    Boolean entryExists = Mono.delay(Duration.ofMillis(260))
            .then(rawTemplate.hasKey(entryKey))
            .block();

    assertThat(entryExists).isFalse();
}
```

并发容量测试写成：

```java
@Test
void concurrentWritesNeverExceedNamespaceCapacity() {
    RedisSemanticCacheWriter bounded = writerWithCapacity(5);

    StepVerifier.create(Flux.range(0, 20)
                    .flatMap(index -> bounded.upsert(entry(
                            NS,
                            hash("concurrent-" + index),
                            NOW.plusMillis(index),
                            4)))
                    .then())
            .verifyComplete();

    Long zsetSize = rawTemplate.opsForZSet()
            .size(bytes(keys.namespaceEntriesKey(NS)))
            .block();
    Long hashCount = rawTemplate.keys(bytes(keys.indexPrefix() + "*"))
            .count()
            .block();
    assertThat(zsetSize).isEqualTo(5);
    assertThat(hashCount).isEqualTo(5);
}
```

- [ ] **Step 2: Run writer test and verify failure**

```bash
mvn -Dtest=RedisSemanticCacheWriterIntegrationTest test
```

Expected: FAIL，因为 Lua 和 Writer 尚不存在。

- [ ] **Step 3: Add the complete atomic Lua script**

```lua
local entryKey = KEYS[1]
local capacityKey = KEYS[2]

local namespaceHash = ARGV[1]
local promptHash = ARGV[2]
local rendererVersion = ARGV[3]
local embeddingSpace = ARGV[4]
local vector = ARGV[5]
local response = ARGV[6]
local createdAt = tonumber(ARGV[7])
local ttlMillis = tonumber(ARGV[8])
local maxEntries = tonumber(ARGV[9])

if createdAt == nil or ttlMillis == nil or maxEntries == nil
        or ttlMillis <= 0 or maxEntries <= 0 then
    return redis.error_reply('invalid semantic cache write arguments')
end

redis.call('HSET', entryKey,
        'namespace_hash', namespaceHash,
        'prompt_hash', promptHash,
        'renderer_version', rendererVersion,
        'embedding_space', embeddingSpace,
        'vector', vector,
        'response', response,
        'created_at', createdAt)
redis.call('PEXPIRE', entryKey, ttlMillis)
redis.call('ZADD', capacityKey, createdAt, entryKey)

local evicted = 0
local cutoff = createdAt - ttlMillis
local stale = redis.call('ZRANGEBYSCORE', capacityKey, '-inf', cutoff)
for _, staleKey in ipairs(stale) do
    redis.call('DEL', staleKey)
    evicted = evicted + 1
end
redis.call('ZREMRANGEBYSCORE', capacityKey, '-inf', cutoff)

local overflow = redis.call('ZCARD', capacityKey) - maxEntries
if overflow > 0 then
    local oldest = redis.call('ZRANGE', capacityKey, 0, overflow - 1)
    for _, oldestKey in ipairs(oldest) do
        redis.call('DEL', oldestKey)
        redis.call('ZREM', capacityKey, oldestKey)
        evicted = evicted + 1
    end
end

redis.call('PEXPIRE', capacityKey, ttlMillis * 2)
return evicted
```

两个 KEYS 都包含相同 `{namespaceHash}` Hash Tag，为未来 Cluster 同 Slot 保留条件；S5 不做 Cluster 验收。

- [ ] **Step 4: Implement binary serialization and script execution**

```java
public final class RedisSemanticCacheWriter {
    private static final Charset UTF_8 = StandardCharsets.UTF_8;

    private final ReactiveRedisTemplate<byte[], byte[]> redisTemplate;
    private final DefaultRedisScript<Long> script;
    private final ObjectMapper objectMapper;
    private final Float32VectorCodec vectorCodec;
    private final RedisSemanticCacheKeyFactory keys;
    private final RedisVectorSchema schema;
    private final Duration ttl;
    private final int maxEntries;

    public RedisSemanticCacheWriter(
            ReactiveRedisTemplate<byte[], byte[]> redisTemplate,
            ObjectMapper objectMapper,
            Float32VectorCodec vectorCodec,
            RedisSemanticCacheKeyFactory keys,
            RedisVectorSchema schema,
            Duration ttl,
            int maxEntries) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.vectorCodec = vectorCodec;
        this.keys = keys;
        this.schema = schema;
        this.ttl = ttl;
        this.maxEntries = maxEntries;
        this.script = new DefaultRedisScript<>();
        this.script.setLocation(new ClassPathResource("redis/semantic_cache_upsert.lua"));
        this.script.setResultType(Long.class);
    }

    public Mono<Long> upsert(SemanticCacheEntry entry) {
        return Mono.fromCallable(() -> arguments(entry))
                .flatMap(arguments -> redisTemplate.execute(
                                script,
                                List.of(
                                        bytes(keys.entryKey(
                                                entry.namespaceHash(), entry.promptHash())),
                                        bytes(keys.namespaceEntriesKey(entry.namespaceHash()))),
                                arguments)
                        .single());
    }

    private List<byte[]> arguments(SemanticCacheEntry entry) throws JsonProcessingException {
        return List.of(
                bytes(entry.namespaceHash()),
                bytes(entry.promptHash()),
                bytes(entry.rendererVersion()),
                bytes(entry.embeddingSpace()),
                vectorCodec.encode(entry.embedding(), schema.dimensions()),
                objectMapper.writeValueAsBytes(entry.responseBody()),
                bytes(Long.toString(entry.createdAt().toEpochMilli())),
                bytes(Long.toString(ttl.toMillis())),
                bytes(Integer.toString(maxEntries)));
    }

    private byte[] bytes(String value) {
        return value.getBytes(UTF_8);
    }
}
```

`Mono.fromCallable` 只执行本地序列化，不包装任何同步 Redis I/O。

- [ ] **Step 5: Run writer integration tests**

```bash
mvn -Dtest=RedisSemanticCacheWriterIntegrationTest test
```

Expected: Docker 可用时 Binary、Replacement、TTL、Capacity、Concurrent Write 全部 PASS；Docker 不可用时 SKIP。

- [ ] **Step 6: Commit atomic writer**

```bash
git add src/main/resources/redis/semantic_cache_upsert.lua \
  src/main/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriter.java \
  src/test/java/com/llmgateway/semantic/redis/RedisSemanticCacheWriterIntegrationTest.java
git commit -m "feat: 原子写入 Redis 语义缓存"
```

---

### Task 6: 实现 RedisStackVectorStore 检索与指标

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisVectorTelemetry.java`
- Create: `src/main/java/com/llmgateway/semantic/redis/RedisStackVectorStore.java`
- Create: `src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java`

**Interfaces:**
- Consumes: `SemanticCacheQuery`、`SemanticCacheEntry`、Index Manager、Search Commands、Writer、Codec、Jackson、Guard 与 Vector Store Properties。
- Produces: 生产 `VectorStore`，一次 FT.SEARCH 同时完成 Namespace/Renderer/Space 过滤和 Top-K KNN。

- [ ] **Step 1: Write failing integration tests for ordering and isolation**

测试类使用以下完整夹具：

```java
private static final Instant NOW = Instant.parse("2026-07-11T09:00:00Z");
private static final String SPACE = "redis-store-space-v1";
private static final String NS_A = RedisSemanticCacheKeyFactory.sha256(
        "tenant-a:deepseek-chat");
private static final String NS_B = RedisSemanticCacheKeyFactory.sha256(
        "tenant-b:deepseek-chat");
private static final float[] UNIT = {1, 0, 0, 0};

private final AtomicLong sequence = new AtomicLong();
private LettuceConnectionFactory springConnectionFactory;
private ReactiveRedisTemplate<byte[], byte[]> rawTemplate;
private ReactiveStringRedisTemplate stringTemplate;
private LettuceRedisSearchConnection searchConnection;
private RedisSearchReactiveCommands commands;
private RedisVectorSchema schema;
private RedisVectorIndexManager indexManager;
private RedisSemanticCacheKeyFactory keys;
private Float32VectorCodec vectorCodec;
private SemanticDependencyGuard guard;
private RedisVectorTelemetry telemetry;
private RedisStackVectorStore store;

@BeforeEach
void setUp() {
    springConnectionFactory = new LettuceConnectionFactory(
            REDIS.getHost(), REDIS.getMappedPort(6379));
    springConnectionFactory.afterPropertiesSet();
    springConnectionFactory.start();
    rawTemplate = new ReactiveRedisTemplate<>(
            springConnectionFactory,
            RedisSerializationContext.raw());
    stringTemplate = new ReactiveStringRedisTemplate(springConnectionFactory);
    ReactiveRedisConnection connection = springConnectionFactory.getReactiveConnection();
    connection.serverCommands().flushDb().block();
    connection.closeLater().block();

    GatewayProperties properties = new GatewayProperties();
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    semantic.setTtl(Duration.ofMinutes(30));
    semantic.setMaxEntriesPerNamespace(100);
    semantic.getEmbedding().setSpaceId(SPACE);
    semantic.getEmbedding().setDimensions(4);
    semantic.getVectorStore().setKeyPrefix("llmgw:semantic");
    semantic.getVectorStore().setTimeout(Duration.ofSeconds(2));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    schema = RedisVectorSchema.from(semantic);
    keys = new RedisSemanticCacheKeyFactory("llmgw:semantic", SPACE);
    vectorCodec = new Float32VectorCodec();
    searchConnection = new LettuceRedisSearchConnection(redisUri());
    commands = new RedisSearchReactiveCommands(searchConnection);
    indexManager = new RedisVectorIndexManager(
            schema,
            commands,
            new RedisIndexInfoParser(),
            stringTemplate,
            registry);
    guard = new SemanticDependencyGuard(properties, registry);
    telemetry = new RedisVectorTelemetry(registry);
    store = storeWithWriter(
            writer(Duration.ofMinutes(30), 100),
            Duration.ofSeconds(2),
            new ObjectMapper());
    indexManager.ensureReady().block();
}

@AfterEach
void tearDown() {
    searchConnection.destroy();
    springConnectionFactory.destroy();
}

private RedisSemanticCacheWriter writer(Duration ttl, int capacity) {
    return new RedisSemanticCacheWriter(
            rawTemplate,
            new ObjectMapper(),
            vectorCodec,
            keys,
            schema,
            ttl,
            capacity);
}

private RedisStackVectorStore storeWithWriter(
        RedisSemanticCacheWriter writer,
        Duration timeout,
        ObjectMapper objectMapper) {
    return new RedisStackVectorStore(
            schema,
            indexManager,
            commands,
            new RedisSearchResponseParser(),
            writer,
            vectorCodec,
            objectMapper,
            guard,
            telemetry,
            timeout);
}

private SemanticCacheEntry entry(
        String namespaceHash,
        String promptHash,
        float[] vector,
        Object response) {
    Instant createdAt = NOW.plusMillis(sequence.getAndIncrement());
    return new SemanticCacheEntry(
            promptHash,
            namespaceHash.equals(NS_A)
                    ? "tenant-a:deepseek-chat"
                    : "tenant-b:deepseek-chat",
            namespaceHash,
            promptHash,
            CanonicalPromptRenderer.VERSION,
            SPACE,
            vector,
            response,
            createdAt,
            createdAt.plus(Duration.ofMinutes(30)));
}

private static SemanticCacheQuery query(
        String namespaceHash,
        String rendererVersion,
        String embeddingSpace,
        float[] vector,
        int topK) {
    String namespace = namespaceHash.equals(NS_A)
            ? "tenant-a:deepseek-chat"
            : "tenant-b:deepseek-chat";
    return new SemanticCacheQuery(
            namespace,
            namespaceHash,
            rendererVersion,
            embeddingSpace,
            vector,
            topK);
}

private static String hash(String value) {
    return RedisSemanticCacheKeyFactory.sha256(value);
}
```

```java
@Test
void returnsCosineSimilarityInDescendingOrderWithoutReturningStoredVectors() {
    store.upsert(entry(NS_A, hash("exact"), new float[]{1, 0, 0, 0}, "cached-a")).block();
    store.upsert(entry(NS_A, hash("near"), new float[]{0.8f, 0.2f, 0, 0}, "cached-b")).block();
    store.upsert(entry(NS_A, hash("far"), new float[]{0, 1, 0, 0}, "cached-c")).block();

    List<ScoredSemanticCacheEntry> results = store.search(query(
            NS_A, "chat-v1", SPACE, new float[]{1, 0, 0, 0}, 2)).block();

    assertThat(results).extracting(result -> result.entry().responseBody())
            .containsExactly("cached-a", "cached-b");
    assertThat(results).extracting(ScoredSemanticCacheEntry::similarity)
            .isSortedAccordingTo(Comparator.reverseOrder());
    assertThat(results.getFirst().similarity()).isCloseTo(1.0f, within(0.0001f));
}

@ParameterizedTest
@MethodSource("isolatedQueries")
void filtersNamespaceRendererAndEmbeddingSpace(SemanticCacheQuery isolatedQuery) {
    store.upsert(entry(NS_A, hash("isolated"), new float[]{1, 0, 0, 0}, "cached")).block();

    assertThat(store.search(isolatedQuery).block()).isEmpty();
}

private static Stream<SemanticCacheQuery> isolatedQueries() {
    return Stream.of(
            query(NS_B, "chat-v1", SPACE, UNIT, 3),
            query(NS_A, "chat-v2", SPACE, UNIT, 3),
            query(NS_A, "chat-v1", "other-space", UNIT, 3));
}
```

覆盖相同 Prompt 替换、复杂 JSON 和 TTL：

```java
@Test
void replacesSamePromptAndRoundTripsJsonResponse() {
    String promptHash = hash("replace");
    store.upsert(entry(NS_A, promptHash, UNIT, Map.of("version", 1))).block();
    store.upsert(entry(NS_A, promptHash, UNIT, Map.of("version", 2))).block();

    List<ScoredSemanticCacheEntry> results = store.search(query(
            NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)).block();

    assertThat(results).hasSize(1);
    assertThat(results.getFirst().entry().responseBody())
            .isEqualTo(Map.of("version", 2));
}

@Test
void expiredEntryIsNotReturnedBySearch() {
    RedisStackVectorStore shortTtlStore = storeWithWriter(
            writer(Duration.ofMillis(200), 10),
            Duration.ofSeconds(2),
            new ObjectMapper());
    shortTtlStore.upsert(entry(NS_A, hash("expires"), UNIT, "cached")).block();

    List<ScoredSemanticCacheEntry> results = Mono.delay(Duration.ofMillis(260))
            .then(shortTtlStore.search(query(
                    NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)))
            .block();

    assertThat(results).isEmpty();
}

@Test
void invalidatesReadyAndRecreatesAnIndexRemovedAtRuntime() throws Exception {
    store.upsert(entry(NS_A, hash("recovery"), UNIT, "cached")).block();
    assertThat(indexManager.isReady()).isTrue();
    var dropped = REDIS.execInContainer(
            "redis-cli", "FT.DROPINDEX", schema.indexName());
    assertThat(dropped.getExitCode()).isZero();

    StepVerifier.create(store.search(query(
                    NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)))
            .expectError(RedisSearchException.class)
            .verify();
    assertThat(indexManager.isReady()).isFalse();

    StepVerifier.create(store.search(query(
                    NS_A, CanonicalPromptRenderer.VERSION, SPACE, UNIT, 3)))
            .expectNextMatches(Objects::nonNull)
            .verifyComplete();
    assertThat(indexManager.isReady()).isTrue();
}
```

首个 Ordering 测试同时验证 Top-K；Redis 不可用的快速失败在 Task 8 使用关闭端口单独测试，避免停止共享容器污染其他用例。

- [ ] **Step 2: Write failing vector metric test**

```java
@Test
void recordsLowCardinalitySearchAndUpsertMetrics() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    RedisVectorTelemetry telemetry = new RedisVectorTelemetry(registry);

    telemetry.record("search", "success", Duration.ofMillis(12));
    telemetry.record("upsert", "timeout", Duration.ofMillis(200));

    assertThat(registry.get("gateway.semantic.vector.operations")
            .tags("operation", "search", "outcome", "success")
            .counter().count()).isEqualTo(1);
    assertThat(registry.get("gateway.semantic.vector.duration")
            .tags("operation", "upsert", "outcome", "timeout")
            .timer().count()).isEqualTo(1);
}
```

- [ ] **Step 3: Run store tests and verify failure**

```bash
mvn -Dtest=RedisStackVectorStoreIntegrationTest test
```

Expected: FAIL，因为 Store 与 Telemetry 尚不存在。

- [ ] **Step 4: Implement exact filtered KNN request**

```java
private List<byte[]> searchArguments(SemanticCacheQuery query) {
    String filter = "(@namespace_hash:{"
            + RedisTagEscaper.escape(query.namespaceHash())
            + "} @renderer_version:{"
            + RedisTagEscaper.escape(query.rendererVersion())
            + "} @embedding_space:{"
            + RedisTagEscaper.escape(query.embeddingSpace())
            + "})=>[KNN " + query.topK()
            + " @vector $query_vector AS vector_distance]";

    List<byte[]> arguments = new ArrayList<>();
    addAscii(arguments,
            schema.indexName(),
            filter,
            "PARAMS", "2", "query_vector");
    arguments.add(vectorCodec.encode(query.vector(), schema.dimensions()));
    addAscii(arguments,
            "SORTBY", "vector_distance", "ASC",
            "LIMIT", "0", Integer.toString(query.topK()),
            "RETURN", "7",
            "namespace_hash",
            "prompt_hash",
            "renderer_version",
            "embedding_space",
            "response",
            "created_at",
            "vector_distance",
            "TIMEOUT", Long.toString(timeout.toMillis()),
            "DIALECT", "2");
    return arguments;
}

private void addAscii(List<byte[]> target, String... values) {
    Arrays.stream(values)
            .map(value -> value.getBytes(StandardCharsets.UTF_8))
            .forEach(target::add);
}
```

`PARAMS 2` 表示一个 Name/Value Pair；查询向量必须作为原始 byte[] 加入，不能 UTF-8 编码。

- [ ] **Step 5: Implement result conversion and distance semantics**

```java
private List<ScoredSemanticCacheEntry> toEntries(
        SemanticCacheQuery query,
        RedisSearchResult result) {
    return result.hits().stream()
            .map(hit -> {
                Map<String, byte[]> fields = hit.fields();
                requireEquals(fields, "namespace_hash", query.namespaceHash());
                requireEquals(fields, "renderer_version", query.rendererVersion());
                requireEquals(fields, "embedding_space", query.embeddingSpace());
                String promptHash = utf8(required(fields, "prompt_hash"));
                double distance = parseDouble(fields, "vector_distance");
                if (!Double.isFinite(distance)) {
                    throw protocol("vector_distance", null);
                }
                float similarity = (float) Math.max(-1.0, Math.min(1.0, 1.0 - distance));
                Object response = readResponse(required(fields, "response"));
                Instant createdAt = Instant.ofEpochMilli(parseLong(fields, "created_at"));
                SemanticCacheCandidate candidate = new SemanticCacheCandidate(
                        promptHash,
                        query.namespace(),
                        query.namespaceHash(),
                        promptHash,
                        query.rendererVersion(),
                        query.embeddingSpace(),
                        response,
                        createdAt);
                return new ScoredSemanticCacheEntry(candidate, similarity);
            })
            .toList();
}

private byte[] required(Map<String, byte[]> fields, String name) {
    byte[] value = fields.get(name);
    if (value == null) {
        throw protocol(name, null);
    }
    return value;
}

private void requireEquals(
        Map<String, byte[]> fields,
        String name,
        String expected) {
    if (!expected.equals(utf8(required(fields, name)))) {
        throw protocol(name, null);
    }
}

private Object readResponse(byte[] response) {
    try {
        return objectMapper.readValue(response, Object.class);
    } catch (IOException error) {
        throw protocol("response", error);
    }
}

private String utf8(byte[] value) {
    return new String(value, StandardCharsets.UTF_8);
}

private double parseDouble(Map<String, byte[]> fields, String name) {
    try {
        return Double.parseDouble(utf8(required(fields, name)));
    } catch (NumberFormatException error) {
        throw protocol(name, error);
    }
}

private long parseLong(Map<String, byte[]> fields, String name) {
    try {
        return Long.parseLong(utf8(required(fields, name)));
    } catch (NumberFormatException error) {
        throw protocol(name, error);
    }
}

private RedisSearchException protocol(String field, Throwable cause) {
    return new RedisSearchException(
            RedisSearchCommand.FT_SEARCH,
            RedisSearchFailure.PROTOCOL,
            cause == null
                    ? new IllegalArgumentException("Invalid Redis Search field: " + field)
                    : cause);
}
```

- [ ] **Step 6: Implement guarded Store and low-cardinality telemetry**

```java
public final class RedisStackVectorStore implements VectorStore {
    private final RedisVectorSchema schema;
    private final RedisVectorIndexManager indexManager;
    private final RedisSearchReactiveCommands commands;
    private final RedisSearchResponseParser searchParser;
    private final RedisSemanticCacheWriter writer;
    private final Float32VectorCodec vectorCodec;
    private final ObjectMapper objectMapper;
    private final SemanticDependencyGuard guard;
    private final RedisVectorTelemetry telemetry;
    private final Duration timeout;

    public RedisStackVectorStore(
            RedisVectorSchema schema,
            RedisVectorIndexManager indexManager,
            RedisSearchReactiveCommands commands,
            RedisSearchResponseParser searchParser,
            RedisSemanticCacheWriter writer,
            Float32VectorCodec vectorCodec,
            ObjectMapper objectMapper,
            SemanticDependencyGuard guard,
            RedisVectorTelemetry telemetry,
            Duration timeout) {
        this.schema = schema;
        this.indexManager = indexManager;
        this.commands = commands;
        this.searchParser = searchParser;
        this.writer = writer;
        this.vectorCodec = vectorCodec;
        this.objectMapper = objectMapper;
        this.guard = guard;
        this.telemetry = telemetry;
        this.timeout = timeout;
    }

    @Override
    public Mono<List<ScoredSemanticCacheEntry>> search(SemanticCacheQuery query) {
        return timed("search", () -> guard.execute(
                SemanticDependency.VECTOR_STORE,
                timeout,
                () -> indexManager.ensureReady()
                        .then(commands.executeMulti(
                                RedisSearchCommand.FT_SEARCH,
                                searchArguments(query)))
                        .map(searchParser::parseSearch)
                        .map(result -> toEntries(query, result))));
    }

    @Override
    public Mono<Void> upsert(SemanticCacheEntry entry) {
        return timed("upsert", () -> guard.execute(
                        SemanticDependency.VECTOR_STORE,
                        timeout,
                        () -> indexManager.ensureReady()
                                .then(writer.upsert(entry))
                                .then(indexManager.refreshDocumentCount()
                                        .onErrorResume(error -> {
                                            indexManager.markNotReady();
                                            return Mono.empty();
                                        }))))
                .then();
    }

    private <T> Mono<T> timed(String operation, Supplier<Mono<T>> action) {
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return action.get()
                    .doOnSuccess(value -> telemetry.record(
                            operation, "success", elapsed(start)))
                    .doOnError(error -> {
                        if (invalidatesIndexReadiness(error)) {
                            indexManager.markNotReady();
                        }
                        telemetry.record(operation, outcome(error), elapsed(start));
                    });
        });
    }

    private boolean invalidatesIndexReadiness(Throwable error) {
        if (error instanceof SemanticDependencyException) {
            return true;
        }
        if (error instanceof RedisSearchException searchError) {
            return searchError.failure() == RedisSearchFailure.INDEX_NOT_FOUND
                    || searchError.failure() == RedisSearchFailure.COMMAND;
        }
        return error instanceof DataAccessException
                || error instanceof RedisConnectionException;
    }

    private String outcome(Throwable error) {
        if (error instanceof SemanticDependencyException dependencyError) {
            return dependencyError.failure() == SemanticDependencyFailure.TIMEOUT
                    ? "timeout"
                    : "circuit_open";
        }
        if (error instanceof RedisSchemaMismatchException) {
            return "schema_mismatch";
        }
        if (error instanceof RedisSearchException searchError
                && searchError.failure() == RedisSearchFailure.PROTOCOL) {
            return "protocol";
        }
        return "unavailable";
    }

    private Duration elapsed(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }
}
```

`outcome` 只返回 `timeout`、`circuit_open`、`schema_mismatch`、`protocol`、`unavailable` 五种固定值；不得使用异常消息。`RedisVectorTelemetry.record` 同时写入：

```java
Counter.builder("gateway.semantic.vector.operations")
        .tag("operation", operation)
        .tag("outcome", outcome)
        .register(registry)
        .increment();
Timer.builder("gateway.semantic.vector.duration")
        .publishPercentileHistogram()
        .tag("operation", operation)
        .tag("outcome", outcome)
        .register(registry)
        .record(duration);
```

`RedisVectorTelemetry` 完整实现为：

```java
public final class RedisVectorTelemetry {
    private final MeterRegistry registry;

    public RedisVectorTelemetry(MeterRegistry registry) {
        this.registry = registry;
    }

    public void record(String operation, String outcome, Duration duration) {
        Counter.builder("gateway.semantic.vector.operations")
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(registry)
                .increment();
        Timer.builder("gateway.semantic.vector.duration")
                .publishPercentileHistogram()
                .tag("operation", operation)
                .tag("outcome", outcome)
                .register(registry)
                .record(duration);
    }
}
```

- [ ] **Step 7: Run vector-store integration tests**

```bash
mvn -Dtest=RedisStackVectorStoreIntegrationTest test
```

Expected: Docker 可用时 Ordering、Isolation、TTL、Replacement、Top-K、JSON、Failure、Metrics 全部 PASS；Docker 不可用时 SKIP。

- [ ] **Step 8: Commit RedisStackVectorStore**

```bash
git add src/main/java/com/llmgateway/semantic/redis/RedisVectorTelemetry.java \
  src/main/java/com/llmgateway/semantic/redis/RedisStackVectorStore.java \
  src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java
git commit -m "feat: 实现 Redis Stack 向量存储"
```

---

### Task 7: 在不改变默认行为前提下装配 Redis Adapter

**Files:**
- Modify: `src/main/java/com/llmgateway/config/SemanticAdapterConfiguration.java`
- Modify: `src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java`
- Create: `src/test/java/com/llmgateway/config/SemanticRedisAdapterConfigurationTest.java`
- Modify: `src/test/java/com/llmgateway/config/SemanticAdapterConfigurationTest.java`

**Interfaces:**
- Consumes: 所有 Redis S5B 组件、`GatewayProperties`、`ObjectMapper`、`MeterRegistry` 与 S5A Guard。
- Produces: `vector-store.type=redis-stack` 时唯一 `VectorStore=RedisStackVectorStore`；默认仍唯一 `InMemoryVectorStore`。

- [ ] **Step 1: Write failing conditional wiring test**

`SemanticRedisAdapterConfigurationTest` 使用独立 Context Runner，避免复用其他测试类的私有配置：

```java
private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
        .withUserConfiguration(
                TestDependencies.class,
                RedisSearchClientConfiguration.class,
                SemanticAdapterConfiguration.class)
        .withPropertyValues(
                "gateway.providers[0].name=test-provider",
                "gateway.providers[0].base-url=http://localhost:9999");

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({GatewayProperties.class, RedisProperties.class})
static class TestDependencies {
    @Bean
    ObjectMapper objectMapper() {
        return new ObjectMapper();
    }

    @Bean
    WebClient.Builder webClientBuilder() {
        return WebClient.builder();
    }

    @Bean
    MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }

    @Bean
    ReactiveRedisConnectionFactory reactiveRedisConnectionFactory() {
        return Mockito.mock(ReactiveRedisConnectionFactory.class);
    }

    @Bean
    ReactiveStringRedisTemplate reactiveStringRedisTemplate(
            ReactiveRedisConnectionFactory connectionFactory) {
        return new ReactiveStringRedisTemplate(connectionFactory);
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
```

```java
@Test
void selectsRedisStackWithoutCreatingInMemoryStore() {
    contextRunner
            .withPropertyValues(
                    "gateway.cache.semantic.vector-store.type=redis-stack",
                    "gateway.cache.semantic.vector-store.key-prefix=llmgw:semantic",
                    "gateway.cache.semantic.embedding.dimensions=4",
                    "gateway.cache.semantic.embedding.space-id=test-space-v1",
                    "spring.data.redis.host=127.0.0.1",
                    "spring.data.redis.port=6379")
            .run(context -> {
                assertThat(context).hasSingleBean(VectorStore.class);
                assertThat(context.getBean(VectorStore.class))
                        .isInstanceOf(RedisStackVectorStore.class);
                assertThat(context).doesNotHaveBean(InMemoryVectorStore.class);
                assertThat(context).hasSingleBean(LettuceRedisSearchConnection.class);
                assertThat(context).hasBean("semanticRawRedisTemplate");
            });
}
```

Context Runner 不执行 `ApplicationRunner`，Lettuce 连接又是 Lazy，因此该测试只验证 Bean 图，不触发真实 Redis。S5A 默认本地 Bean 测试保持不变。

- [ ] **Step 2: Run wiring tests and verify failure**

```bash
mvn -Dtest=SemanticAdapterConfigurationTest,SemanticRedisAdapterConfigurationTest test
```

Expected: FAIL，因为 Redis Store 尚未在配置类中装配。

- [ ] **Step 3: Add Redis component beans**

在 `RedisSearchClientConfiguration` 中增加集中创建：

```java
@Bean
RedisVectorSchema redisVectorSchema(GatewayProperties properties) {
    return RedisVectorSchema.from(properties.getCache().getSemantic());
}

@Bean
RedisSemanticCacheKeyFactory redisSemanticCacheKeyFactory(GatewayProperties properties) {
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    return new RedisSemanticCacheKeyFactory(
            semantic.getVectorStore().getKeyPrefix(),
            semantic.getEmbedding().getSpaceId());
}

@Bean
Float32VectorCodec float32VectorCodec() {
    return new Float32VectorCodec();
}

@Bean
RedisSearchResponseParser redisSearchResponseParser() {
    return new RedisSearchResponseParser();
}

@Bean
RedisIndexInfoParser redisIndexInfoParser() {
    return new RedisIndexInfoParser();
}

@Bean
RedisVectorTelemetry redisVectorTelemetry(MeterRegistry registry) {
    return new RedisVectorTelemetry(registry);
}
```

继续以显式 `@Bean` 创建 Manager 与 Writer：

```java
@Bean
RedisVectorIndexManager redisVectorIndexManager(
        RedisVectorSchema schema,
        RedisSearchReactiveCommands commands,
        RedisIndexInfoParser infoParser,
        ReactiveStringRedisTemplate redisTemplate,
        MeterRegistry meterRegistry) {
    return new RedisVectorIndexManager(
            schema,
            commands,
            infoParser,
            redisTemplate,
            meterRegistry);
}

@Bean
RedisSemanticCacheWriter redisSemanticCacheWriter(
        GatewayProperties properties,
        @Qualifier("semanticRawRedisTemplate")
        ReactiveRedisTemplate<byte[], byte[]> semanticRawRedisTemplate,
        ObjectMapper objectMapper,
        Float32VectorCodec vectorCodec,
        RedisSemanticCacheKeyFactory keys,
        RedisVectorSchema schema) {
    GatewayProperties.Semantic semantic = properties.getCache().getSemantic();
    return new RedisSemanticCacheWriter(
            semanticRawRedisTemplate,
            objectMapper,
            vectorCodec,
            keys,
            schema,
            semantic.getTtl(),
            semantic.getMaxEntriesPerNamespace());
}
```

所有 TTL、容量、Timeout、Dimensions 都从同一个 `GatewayProperties.Semantic` 读取，不在构造器中重复写默认值。

- [ ] **Step 4: Add the conditional production VectorStore**

在 `SemanticAdapterConfiguration` 增加：

```java
@Bean
@ConditionalOnProperty(
        prefix = "gateway.cache.semantic.vector-store",
        name = "type",
        havingValue = "redis-stack")
VectorStore redisStackVectorStore(
        GatewayProperties properties,
        RedisVectorSchema schema,
        RedisVectorIndexManager indexManager,
        RedisSearchReactiveCommands commands,
        RedisSearchResponseParser searchParser,
        RedisSemanticCacheWriter writer,
        Float32VectorCodec vectorCodec,
        ObjectMapper objectMapper,
        SemanticDependencyGuard guard,
        RedisVectorTelemetry telemetry) {
    return new RedisStackVectorStore(
            schema,
            indexManager,
            commands,
            searchParser,
            writer,
            vectorCodec,
            objectMapper,
            guard,
            telemetry,
            properties.getCache().getSemantic().getVectorStore().getTimeout());
}
```

`inMemoryVectorStore` 的条件保持 `havingValue="in-memory", matchIfMissing=true`，两种配置不能同时产生 Bean。

- [ ] **Step 5: Run adapter and profile regression tests**

```bash
mvn -Dtest=SemanticAdapterConfigurationTest,SemanticRedisAdapterConfigurationTest,SemanticCacheDemoProfileTest test
```

Expected: PASS；默认与本地 Demo 不创建 Redis Search 专用连接，Redis Profile 只创建一个生产 VectorStore。

- [ ] **Step 6: Commit conditional Redis wiring**

```bash
git add src/main/java/com/llmgateway/config/SemanticAdapterConfiguration.java \
  src/main/java/com/llmgateway/config/RedisSearchClientConfiguration.java \
  src/test/java/com/llmgateway/config/SemanticRedisAdapterConfigurationTest.java \
  src/test/java/com/llmgateway/config/SemanticAdapterConfigurationTest.java
git commit -m "feat: 条件化装配 Redis Stack 向量存储"
```

---

### Task 8: 验证 Redis 故障语义与全量回归

**Files:**
- Modify: `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`
- Modify: `src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java`

**Interfaces:**
- Consumes: 完整 S5A + S5B。
- Produces: Redis 查询/写入失败不影响生成响应、跨租户/模型/Renderer/Space 完全隔离的可回归证据。

- [ ] **Step 1: Add explicit pipeline fail-open assertions**

Lookup Error 测试完整改为：

```java
@Test
void lookupErrorFailOpensWithoutSemanticStore() {
    TestSemanticCache semanticCache = TestSemanticCache.lookupError();
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    GatewayResponse response = stage.handle(context, providerChain(providerCalls)).block();

    assertThat(response).isNotNull();
    assertThat(response.status()).isEqualTo(HttpStatus.OK);
    assertThat(response.body()).isEqualTo(Map.of("answer", "provider"));
    assertThat(context.semanticLookupResult()).contains("ERROR");
    assertThat(context.semanticBypassReason()).contains("LOOKUP_ERROR");
    assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_BYPASS");
    assertThat(providerCalls).hasValue(1);
    assertThat(semanticCache.lookupCalls).hasValue(1);
    assertThat(semanticCache.storeCalls).hasValue(0);
}
```

写回失败测试完整改为：

```java
@Test
void storeErrorStillReturnsProviderResponse() {
    TestSemanticCache semanticCache = TestSemanticCache.storeError();
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    GatewayResponse response = stage.handle(context, providerChain(providerCalls)).block();

    assertThat(response).isNotNull();
    assertThat(response.status()).isEqualTo(HttpStatus.OK);
    assertThat(response.body()).isEqualTo(Map.of("answer", "provider"));
    assertThat(context.semanticStoreResult()).contains("FAILED");
    assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_MISS");
    assertThat(providerCalls).hasValue(1);
    assertThat(semanticCache.storeCalls).hasValue(1);
}
```

- [ ] **Step 2: Add unavailable Redis integration case**

```java
@Test
void unavailableRedisReturnsQuickErrorForStageToFailOpen() {
    RedisURI unavailableUri = RedisURI.Builder
            .redis("127.0.0.1", closedPort())
            .withTimeout(Duration.ofMillis(100))
            .build();
    LettuceRedisSearchConnection unavailableConnection =
            new LettuceRedisSearchConnection(unavailableUri);
    try {
        RedisSearchReactiveCommands unavailableCommands =
                new RedisSearchReactiveCommands(unavailableConnection);
        RedisVectorIndexManager unavailableManager = new RedisVectorIndexManager(
                schema,
                unavailableCommands,
                new RedisIndexInfoParser(),
                stringTemplate,
                new SimpleMeterRegistry());
        RedisStackVectorStore unavailableStore = new RedisStackVectorStore(
                schema,
                unavailableManager,
                unavailableCommands,
                new RedisSearchResponseParser(),
                writer(Duration.ofMinutes(30), 10),
                vectorCodec,
                new ObjectMapper(),
                guard,
                telemetry,
                Duration.ofMillis(100));

        long start = System.nanoTime();
        StepVerifier.create(unavailableStore.search(query(
                        NS_A, "chat-v1", SPACE, UNIT, 3)))
                .expectError()
                .verify();

        assertThat(unavailableManager.isReady()).isFalse();

        assertThat(Duration.ofNanos(System.nanoTime() - start))
                .isLessThan(Duration.ofSeconds(1));
    } finally {
        unavailableConnection.destroy();
    }
}

private int closedPort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
        return socket.getLocalPort();
    }
}
```

- [ ] **Step 3: Run all S5B focused tests**

```bash
mvn -Dtest='com.llmgateway.semantic.redis.*Test,com.llmgateway.config.*Semantic*Test,com.llmgateway.pipeline.stage.SemanticCacheStageTest,com.llmgateway.semantic.DefaultSemanticCacheTest' test
```

Expected: Unit Test 全部 PASS；Docker 可用时 Redis Stack 集成测试 PASS，否则仅集成测试明确 SKIP。

- [ ] **Step 4: Run complete clean suite**

```bash
mvn clean test
```

Expected: 所有非环境依赖测试 PASS；无真实 API Key 需求；Docker 不可用不导致失败。

- [ ] **Step 5: Verify dependency boundary and secret safety**

```bash
mvn -q dependency:tree -Dincludes=org.redisson,redis.clients,org.testcontainers,io.lettuce
git diff --check
if git diff | rg -q 'sk-[A-Za-z0-9._-]{16,}'; then
  echo 'secret-like value found in diff'
  exit 1
fi
```

Expected: 运行时只有 Spring Boot 管理的 Lettuce；Testcontainers 仅为 Test Scope；没有 Redisson/Jedis；Diff 无 Secret。不要读取或打印 `.env`。

- [ ] **Step 6: Commit failure regression tests**

```bash
git add src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java \
  src/test/java/com/llmgateway/semantic/redis/RedisStackVectorStoreIntegrationTest.java
git commit -m "test: 验证 Redis 语义缓存故障降级"
```

## S5B Completion Gate

- `Float32VectorCodec` 的 little-endian 与非法向量测试通过。
- 生产依赖没有 Redisson/Jedis，Search 命令只通过 Lettuce Reactive `dispatch`。
- 一条长期复用连接承载 FT 命令，失败后可由后续请求重新连接。
- 固定 Redis Stack 镜像下索引首次创建、幂等、并发、Fingerprint 和维度冲突测试通过。
- FT.SEARCH 在一次查询中完成 Namespace、Renderer、Space 与 KNN 过滤。
- Redis Hash 不含原始/规范化 Prompt、租户名或逻辑模型名。
- Lua 对 Hash、TTL、容量 ZSet 和淘汰执行原子写入；TTL、容量、覆盖与并发测试通过。
- Redis Search/Upsert 具有 200ms 超时、独立 Circuit Breaker 与低基数指标。
- `gateway.semantic.index.documents` 从 `FT.INFO num_docs` 在初始化和写入后刷新，不误用 Redis `DBSIZE`。
- Redis 不可连接时降级启动并在请求路径 fail-open；Schema Mismatch 在可连接的生产启动中 fail-fast。
- 连接、超时或 `INDEX_NOT_FOUND` 会清除 Ready；依赖恢复后的下一请求通过单飞 `FT.INFO/FT.CREATE` 重新初始化。
- 默认本地 Adapter 与 `semantic.enabled=false` 行为不变。
- `mvn clean test` 通过后才能进入 S5C 真实评测与交付。
