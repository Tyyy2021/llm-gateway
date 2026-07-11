# Semantic Cache Design

Date: 2026-07-02
Status: M3-S1 through M3-S4 implemented; M3-S5 pending
Milestone: M3 cache depth

## Context

The gateway already has a conservative exact cache:

- It only serves non-streaming requests.
- It rejects tool calls, `n > 1`, high `temperature`, and high `top_p`.
- It uses an output-affecting whitelist to build the cache key.
- It has same-key single-flight protection for concurrent cold misses.
- It records actual cost for upstream calls and saved cost for exact-cache hits and coalesced waiters.

Semantic cache builds on top of that foundation. It should not be framed as "return any similar old answer". It is a guarded cost and latency optimization for deterministic, low-risk chat completion traffic.

## Goals

1. Reduce duplicate provider calls for semantically equivalent low-temperature prompts.
2. Keep correctness boundaries explicit enough to defend in an interview.
3. Preserve the OpenAI-compatible response contract for clients.
4. Reuse the existing pipeline, cost accounting, and observability model instead of introducing a parallel path.
5. Start with a local deterministic implementation that is testable without external embedding or vector database dependencies, while leaving clear adapter boundaries for production embeddings and vector stores.

## Non-Goals

- No semantic cache hit for streaming responses in the MVP.
- No semantic reuse for tool calls, `tool_choice`, multiple completions, or high-randomness generation.
- No cross-tenant sharing by default.
- No external vector database requirement in the MVP.
- No attempt to guarantee factual freshness for time-sensitive prompts. The cache remains TTL-bound and opt-out capable.

## Approach Options

### Option A: Merge semantic lookup into `ExactCacheStage`

This keeps all cache logic in one class, but it makes the stage responsible for exact lookup, single-flight, embedding, vector search, semantic write-through, and fallback behavior. That would make a core stage too large and harder to test.

### Option B: Add a dedicated `SemanticCacheStage` after exact cache

This keeps exact cache behavior stable and adds semantic lookup only when exact cache misses. The semantic stage can have its own eligibility rules, embedding client, vector store, metrics, and tests.

This is the recommended option.

### Option C: Move cache into provider abstraction

This would let provider implementations decide whether to call upstream or return cached content, but it mixes transport/provider behavior with gateway governance. It also makes cost attribution and cache observability less direct.

## Decision

Use Option B: add a dedicated `SemanticCacheStage` ordered after `ExactCacheStage` and before `ProviderCallStage`.

Target non-stream pipeline:

```text
ObservabilityStage       @Order(-200)
ResponseMetadataStage    @Order(-100)
GatewayPreflightStage    @Order(0)
ExactCacheStage          @Order(200)
SemanticCacheStage       @Order(300)
ProviderCallStage        @Order(LOWEST_PRECEDENCE)
```

The exact cache remains the fastest and safest path. Semantic cache is evaluated only when:

- exact cache is bypassed by miss, not hit;
- request-level cache switch is not off;
- the request passes semantic cache eligibility gates.

## Request Flow

1. `GatewayPreflightStage` authenticates, rate-limits, and selects the routing decision.
2. `ExactCacheStage` checks exact cache.
3. If exact cache hits, the response returns with `cacheStatus=HIT`.
4. If exact cache has a cold in-flight request for the same key, waiters return with `cacheStatus=COALESCED`.
5. If exact cache misses, `SemanticCacheStage` checks semantic eligibility.
6. If eligible, `SemanticCacheStage` renders a canonical prompt, obtains an embedding, and searches the vector store in the request namespace.
7. If top similarity is above threshold, it returns the stored response with `cacheStatus=SEMANTIC_HIT`.
8. If there is no acceptable semantic match, the request continues to `ProviderCallStage`.
9. On successful upstream response, exact cache stores the exact key and semantic cache stores the vector entry.
10. Semantic-hit responses are not materialized into exact cache in the MVP.
11. Cache store failures are swallowed and counted; client success must not depend on cache persistence.

## Exact And Semantic Write-Through Boundary

`ExactCacheStage` currently wraps downstream stages on cache miss and writes successful responses back to Redis. After adding `SemanticCacheStage`, a semantic hit will also be a successful downstream response. The MVP must not let that implicitly populate exact cache.

Decision:

- exact cache stores provider-backed responses only;
- semantic cache stores provider-backed responses only;
- semantic hits remain visible as `SEMANTIC_HIT` instead of being hidden by future exact hits for the same prompt.

Implementation implication:

- update exact write-through to require `context.upstreamProvider().isPresent()` before storing;
- `ProviderCallStage` already sets the upstream provider through the resilient caller path;
- semantic hits do not set `upstreamProvider`, so they are returned without exact materialization.

This keeps exact cache semantics clean: an exact hit means the same normalized request was answered by an upstream provider before, not by a previous semantic approximation.

## Correctness Gates

Semantic cache must be at least as conservative as exact cache.

Required request gates:

- `stream` must be `false`.
- `temperature` must be present unless config explicitly allows missing temperature.
- `temperature <= gateway.cache.semantic.only-when-temperature-below`.
- `top_p <= gateway.cache.semantic.only-when-top-p-below` when `top_p` is present.
- `n` must be absent or `1`.
- `tools` and `tool_choice` must be absent.
- `x-gateway-cache: off` disables exact and semantic cache.
- Only `2xx` successful provider responses can be stored.
- Responses must contain usage information if saved-cost accounting is expected.

Additional semantic gates:

- Similarity must be at or above a high threshold, default `0.95`.
- Entry TTL must be valid.
- Entry namespace must match.
- Entry model must match the public model alias.
- Prompt canonicalization version must match the current renderer version.

## Namespace Model

Semantic cache stores are tenant-scoped by default:

```text
semantic:<tenant>:<model>
```

Reasoning:

- Semantic search stores prompt-derived vectors and responses.
- Cross-tenant semantic reuse can leak private business context through cached answers.
- The gateway already has `ApiKeyInfo.tenant`, so tenant isolation is available without a new auth model.

Future shared-cache mode can be added explicitly:

```yaml
gateway:
  cache:
    semantic:
      namespace-scope: tenant # tenant | global
```

Default must remain `tenant`.

Anonymous requests use namespace tenant `anonymous`, but production deployments should keep auth enabled.

## Canonical Prompt Rendering

Semantic embedding input should be generated from a normalized, output-affecting request view. It must not include transport-only or observability-only fields.

Included fields:

- public model alias
- ordered chat messages with role and content
- `response_format`
- `max_tokens`
- `stop`
- penalties and `logit_bias` when present

Excluded fields:

- `stream`
- `stream_options`
- `user`
- request id
- unknown passthrough fields that are not explicitly output-affecting
- headers

The renderer should have a version string, for example `chat-v1`. Vector entries store this version so a future renderer change cannot accidentally match old embeddings.

## Components

### `SemanticCacheStage`

Pipeline stage responsible for:

- honoring `x-gateway-cache: off`;
- checking semantic cache eligibility;
- calling `SemanticCache.lookup`;
- short-circuiting with `SEMANTIC_HIT`;
- writing semantic entries after successful upstream responses;
- failing open on semantic cache lookup/store errors.

### `SemanticCache`

Core port used by the stage.

```java
public interface SemanticCache {
    boolean isCacheable(ChatRequest request);

    Mono<SemanticCacheLookup> lookup(GatewayContext context);

    Mono<Void> store(GatewayContext context, GatewayResponse response);
}
```

### `EmbeddingClient`

Adapter boundary for embedding generation.

```java
public interface EmbeddingClient {
    Mono<float[]> embed(String model, String input);
}
```

MVP implementation:

- `LocalLexicalEmbeddingClient`
- deterministic token hashing / bag-of-words style vectors
- no network dependency
- useful for tests and local demos
- clearly documented as a demo embedding, not a production semantic model

Production adapters can later call an OpenAI-compatible embedding endpoint or another embedding provider.

### `VectorStore`

Adapter boundary for vector search and upsert.

```java
public interface VectorStore {
    Mono<List<ScoredVectorEntry>> search(String namespace, float[] vector, int topK);

    Mono<Void> upsert(VectorEntry entry);
}
```

MVP implementation:

- `InMemoryVectorStore`
- `ConcurrentHashMap<String, List<VectorEntry>>`
- lazy TTL cleanup on lookup
- bounded entry count per namespace to avoid unbounded local memory growth

Future implementations:

- Redis Stack vector index
- pgvector
- Milvus or other managed vector database

### `CanonicalPromptRenderer`

Responsible for:

- converting `ChatRequest` to stable embedding input;
- sharing the same output-affecting philosophy as `ExactCacheKeyGenerator`;
- exposing a renderer version;
- keeping prompt normalization testable without cache infrastructure.

### Data Model

Each vector entry should contain:

- `id`
- `namespace`
- `tenant`
- `model`
- `promptHash`
- `rendererVersion`
- `embeddingModel`
- `embedding`
- `responseBody`
- `usage`
- `pricedProvider`
- `createdAt`
- `expiresAt`

The `promptHash` is not the lookup key. It is used for traceability, dedupe, and debugging.

## Cache Status Taxonomy

Current statuses:

- `BYPASS`
- `MISS`
- `HIT`
- `COALESCED`

Semantic cache adds:

- `SEMANTIC_HIT`: semantic lookup returned a stored response.
- `SEMANTIC_MISS`: semantic lookup was eligible but no entry crossed the threshold.
- `SEMANTIC_BYPASS`: semantic cache was enabled but the request did not pass semantic gates.

Cost accounting rules:

- `HIT`, `COALESCED`, and `SEMANTIC_HIT` are saved-cost states.
- `MISS`, `BYPASS`, `SEMANTIC_MISS`, and `SEMANTIC_BYPASS` are not saved-cost states.

Provider tag rules:

- `HIT`, `COALESCED`, and `SEMANTIC_HIT` use provider tag `cache`.
- Miss and bypass states use the selected upstream provider when a provider call happens.

Response headers:

- `x-gateway-cache: SEMANTIC_HIT` for semantic hits.
- `x-gateway-cache-key` should not expose raw semantic vectors or prompt text.
- A future diagnostic header may expose a rounded similarity score only in debug profiles, not by default.

## Metrics

Add semantic-specific metrics without breaking existing gateway metrics:

```text
gateway.semantic_cache.requests{model, outcome}
gateway.semantic_cache.lookup.latency{model, outcome}
gateway.semantic_cache.similarity{model}
gateway.semantic_cache.entries{namespace_scope}
gateway.semantic_cache.errors{operation}
```

`outcome` values:

- `hit`
- `miss`
- `bypass`
- `error_open`

Existing metrics continue to use `cache=<status>` tags:

- `gateway.requests`
- `gateway.latency`
- `gateway.tokens`
- `gateway.cost.usd`
- `gateway.cost.saved.usd`

Grafana should add semantic hit/miss panels after the implementation has stable metric names.

## Failure Handling

Semantic cache must be fail-open:

- Embedding timeout: record `gateway.semantic_cache.errors{operation="embed"}` and call upstream.
- Vector search timeout or error: record error and call upstream.
- Vector store write error: record error and still return the upstream response.
- Serialization error for stored response: record error and skip the entry.

Embedding lookup should have its own short timeout, default `300ms`, so semantic cache cannot dominate request latency.

## Configuration

Proposed Spring configuration:

```yaml
gateway:
  cache:
    semantic:
      enabled: false
      ttl: 30m
      threshold: 0.95
      top-k: 3
      max-entries-per-namespace: 10000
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
```

Create a `semantic-cache-demo` profile with:

- mock priced provider
- semantic cache enabled
- local lexical embedding
- in-memory vector store
- low latency mock response

This lets the project show semantic cache behavior in CI/local demos without external keys.

## Testing Plan

Unit tests:

- semantic cache rejects stream requests;
- semantic cache rejects high temperature;
- semantic cache rejects high `top_p`;
- semantic cache rejects `n > 1`;
- semantic cache rejects `tools` and `tool_choice`;
- `x-gateway-cache: off` bypasses semantic lookup;
- canonical renderer ignores transport-only fields;
- namespace is tenant + model by default;
- local lexical embeddings are deterministic;
- vector store respects TTL;
- vector store respects max entries per namespace.

Pipeline tests:

- exact cache hit does not call semantic cache;
- exact miss and semantic hit short-circuits provider call;
- semantic miss calls provider and stores semantic entry after success;
- semantic lookup failure calls provider;
- semantic store failure still returns provider response;
- tenant A cannot hit tenant B's semantic entry;
- model A cannot hit model B's semantic entry.

Cost and observability tests:

- `SEMANTIC_HIT` records saved cost;
- `SEMANTIC_HIT` uses provider tag `cache`;
- `SEMANTIC_MISS` records actual upstream cost;
- semantic hit/miss/bypass counters increment;
- request log includes the semantic cache status.

Benchmark and demo:

- add a semantic cache smoke script or extend the current benchmark script with a semantic phase;
- compare exact miss plus semantic hit against cache bypass under the priced mock provider;
- produce a Markdown report with hit rate, latency, QPS, actual cost, and saved cost.

## Implementation Milestones

### M3-S1: Semantic Cache Interfaces and Local Store

Status: complete.

- Add `SemanticCache`, `EmbeddingClient`, `VectorStore`, and renderer interfaces.
- Add local lexical embedding and in-memory vector store.
- Add config properties.
- Add unit tests for gates, renderer, namespace, and vector store.

### M3-S2: Pipeline Integration

Status: complete.

- Add `SemanticCacheStage @Order(300)`.
- Integrate semantic hit, miss, and bypass statuses.
- Add write-through after successful provider response.
- Add fail-open behavior and focused pipeline tests.

### M3-S3: Cost and Observability Integration

Status: complete.

- Treat `SEMANTIC_HIT` as saved cost.
- Update provider tag logic to report semantic hits as `cache`.
- Add semantic metrics.
- Update request logs and response headers.

### M3-S4: Demo and Evidence

Status: complete.

- Add `semantic-cache-demo` profile.
- Add README instructions.
- Add benchmark/report output under `docs/performance`.
- Update Grafana dashboard after metric names are stable.

### M3-S5: Production Adapter Design

Status: pending.

- Add design notes for real embedding providers and vector databases.
- Keep this as a follow-up unless the project needs production vector storage before resume submission.

## Risks and Mitigations

False positive semantic matches:

- use high default threshold;
- require same tenant, same model, same renderer version;
- keep strict cacheability gates;
- make request-level opt-out available.

Stale answers:

- enforce TTL;
- keep semantic cache disabled by default;
- recommend bypass for time-sensitive client workflows.

Tenant leakage:

- tenant namespace by default;
- do not expose prompt text or vectors in response headers;
- do not add global namespace unless explicitly configured.

Embedding latency:

- short timeout;
- fail-open to upstream;
- local demo embedding for tests and benchmarks.

Memory growth:

- max entries per namespace;
- lazy expiration;
- future external vector store adapter.

Embedding model drift:

- store embedding model and renderer version on every entry;
- namespace or filter by embedding model.

## Interview Narrative

This feature is valuable because it demonstrates backend depth beyond a basic proxy:

- It makes a clear correctness trade-off: exact cache first, semantic cache only under conservative gates.
- It separates cache lookup, embedding, vector storage, and provider calls through stable interfaces.
- It accounts for saved cost instead of just latency.
- It addresses multi-tenant isolation, fail-open behavior, TTL, and metric visibility.
- It starts with a testable local implementation and leaves production adapters as clean extensions.
