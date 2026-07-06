# Semantic Cache M3 Implementation Design

Date: 2026-07-06
Status: approved for planning

## Context

The gateway already has exact cache, cost accounting, single-flight protection, Prometheus/Grafana observability, and local benchmark evidence. The next depth milestone is semantic cache, but it must be implemented in phases so correctness, tenant isolation, and observability stay defensible.

The existing design in `docs/design/semantic-cache-design.md` remains the high-level reference. This spec narrows the implementation sequence and explicitly moves production embedding/vector database adapters to S5.

## Goals

- Add semantic cache capability without weakening exact cache correctness.
- Keep the first implementation deterministic and testable without external services.
- Preserve OpenAI-compatible request and response behavior.
- Make semantic cache behavior explainable in interviews: eligibility gates, namespace isolation, TTL, similarity threshold, fail-open behavior, and cost attribution.
- Leave adapter boundaries for real embedding providers and vector stores, but do not implement them before the local end-to-end path is stable.

## Non-Goals For S1-S4

- No production embedding provider integration.
- No Redis Stack, pgvector, Milvus, or managed vector database integration.
- No semantic cache hit for streaming responses.
- No semantic reuse for tool calls, `tool_choice`, `n > 1`, high `temperature`, or high `top_p`.
- No global cross-tenant semantic cache by default.

## Milestone Plan

### M3-S1: Semantic Cache Core

Build the local semantic-cache foundation under `src/main/java/com/llmgateway/semantic`.

Components:

- `CanonicalPromptRenderer`
  - Renders an output-affecting, stable text view of `ChatRequest`.
  - Includes public model alias, ordered chat messages, `response_format`, `max_tokens`, `stop`, penalties, and `logit_bias` when present.
  - Excludes `stream`, `stream_options`, `user`, request ids, headers, and unknown noise fields.
  - Exposes a renderer version such as `chat-v1`.

- `EmbeddingClient`
  - Port for embedding generation.
  - S1 implementation: `LocalLexicalEmbeddingClient`.
  - Deterministic, local, no network dependency.

- `VectorStore`
  - Port for vector search and upsert.
  - S1 implementation: `InMemoryVectorStore`.
  - Supports namespace isolation, cosine similarity, top-k search, TTL, and max entries per namespace.

- Semantic data records
  - `SemanticCacheEntry`
  - `SemanticCacheLookup`
  - Scored search result type if useful.

- Configuration
  - Add semantic cache config under `GatewayProperties.Cache`.
  - Default `enabled=false`.
  - Include TTL, threshold, top-k, max entries per namespace, namespace scope, temperature/top-p gates, embedding type/model/timeout, and vector-store type.

S1 must not add `SemanticCacheStage` or change the live request path.

### M3-S2: Pipeline Integration

Add `SemanticCacheStage @Order(300)` after `ExactCacheStage` and before `ProviderCallStage`.

Required behavior:

- Exact cache hit skips semantic cache.
- Exact cache miss can check semantic cache when semantic cache is enabled and request gates pass.
- Semantic hit short-circuits provider call and returns `cacheStatus=SEMANTIC_HIT`.
- Semantic miss continues to provider and writes a semantic entry after successful provider response.
- Semantic lookup/store errors fail open to provider.
- `x-gateway-cache: off` disables both exact and semantic cache.
- Update `ExactCacheStage` so exact write-through only stores provider-backed responses. Semantic hits must not materialize into exact cache in the MVP.

### M3-S3: Cost And Observability

Integrate semantic statuses into existing telemetry.

Required behavior:

- `SEMANTIC_HIT` counts as saved cost.
- `SEMANTIC_HIT` uses provider tag `cache`.
- `SEMANTIC_MISS` and `SEMANTIC_BYPASS` do not count as saved cost.
- Request logs and response headers expose the semantic cache status.
- Add semantic-specific metrics for request outcome, lookup latency, similarity, entry count, and fail-open errors.

### M3-S4: Demo And Evidence

Add a local, repeatable demonstration.

Deliverables:

- `semantic-cache-demo` Spring profile using priced mock provider, local lexical embedding, and in-memory vector store.
- README commands showing miss then semantic hit behavior.
- Benchmark or smoke script output under `docs/performance`.
- Grafana panels after metric names are stable.

### M3-S5: Production Adapter

Add or design real production adapters only after S1-S4 are working.

Scope:

- OpenAI-compatible embedding adapter.
- At least one real vector-store adapter design or implementation, such as Redis Stack, pgvector, or Milvus.
- Keep adapters behind `EmbeddingClient` and `VectorStore`; do not leak provider-specific concerns into `SemanticCacheStage`.
- Preserve the local lexical/in-memory path for tests and demos.

## S1 Detailed Design

S1 is a pure core layer. It should compile and pass tests without Redis, Docker, external APIs, or an application server.

### Canonical Prompt Rendering

The renderer returns a `RenderedPrompt` containing:

- `version`
- `text`
- `hash`

The hash is for traceability and dedupe, not for exact cache lookup. The renderer should use structured request fields rather than serializing the full request object.

### Local Lexical Embedding

The local embedding model should:

- tokenize normalized prompt text;
- hash tokens into a fixed-size vector;
- apply simple term frequency weights;
- L2-normalize the result;
- produce deterministic output for the same input.

This is not a production semantic model. Its purpose is deterministic local validation of semantic-cache plumbing and tests.

### In-Memory Vector Store

The in-memory store should:

- keep entries in a `ConcurrentHashMap<String, List<SemanticCacheEntry>>` or equivalent namespace map;
- lazily remove expired entries on search/upsert;
- enforce max entries per namespace;
- return scored results sorted by descending cosine similarity;
- never expose prompt text or vectors through response headers.

### Namespace

Default namespace:

```text
tenant:model
```

The default scope is tenant. Global sharing can be added later only through explicit config.

## Testing Requirements

S1 tests:

- renderer ignores transport-only fields and unknown noise;
- renderer output changes when output-affecting fields change;
- local embedding is deterministic;
- similar lexical prompts score higher than unrelated prompts;
- vector store respects tenant namespace isolation;
- vector store respects model namespace isolation;
- vector store ignores expired entries;
- vector store enforces max entries per namespace;
- semantic config defaults keep semantic cache disabled.

S2 tests:

- exact hit skips semantic lookup;
- exact miss plus semantic hit skips provider call;
- semantic miss calls provider and stores provider-backed response;
- lookup failure calls provider;
- store failure still returns provider response;
- semantic hit does not write into exact cache;
- `x-gateway-cache: off` bypasses semantic cache.

S3 tests:

- `SEMANTIC_HIT` records saved cost;
- `SEMANTIC_HIT` provider tag is `cache`;
- semantic metrics increment for hit, miss, bypass, and fail-open error.

## Risks And Controls

False positive matches:

- high default threshold;
- same tenant, model, renderer version, and embedding model;
- strict request gates;
- request-level cache off switch.

Tenant leakage:

- tenant namespace by default;
- no global cache mode in S1-S4 unless explicitly added later;
- no prompt text or vector details in headers.

Stale responses:

- TTL required;
- semantic cache disabled by default;
- semantic cache only for low-randomness, non-tool, non-stream traffic.

External dependency instability:

- S1-S4 do not depend on external embedding or vector storage;
- S5 adapters remain replaceable behind ports.

## Approval Boundary

Implementation should start with M3-S1 only:

- create semantic core package;
- add config;
- add focused unit tests;
- do not add `SemanticCacheStage`;
- do not modify live request behavior beyond configuration classes required for S1.

S2-S5 should be planned and implemented as separate commits after S1 passes verification.
