# Semantic Cache S2 Pipeline Integration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Safely integrate semantic cache into the non-stream gateway pipeline after exact-cache miss and before provider call.

**Architecture:** Add a `SemanticCache` service and `SemanticCacheStage @Order(300)` that use the S1 renderer, embedding client, and vector store. Add explicit provider-backed response state to `GatewayContext` so exact and semantic write-through only persist real provider responses. Treat `x-gateway-cache: off` as a global cache bypass and keep S3 observability/cost work out of this phase.

**Tech Stack:** Java 21, Spring WebFlux/Reactor `Mono`, Spring ordered pipeline stages, JUnit 5, AssertJ, Reactor Test.

---

## File Structure

- Modify `src/main/java/com/llmgateway/pipeline/GatewayContext.java`
  - Add `providerBackedResponse`, `semanticCacheStatus`, and `semanticBypassReason`.
- Modify `src/main/java/com/llmgateway/pipeline/stage/ProviderCallStage.java`
  - Set `providerBackedResponse=true` only after a successful non-stream provider response body is materialized.
- Modify `src/main/java/com/llmgateway/pipeline/stage/ExactCacheStage.java`
  - Store exact cache only for `200 OK` provider-backed responses.
- Create `src/main/java/com/llmgateway/semantic/SemanticCache.java`
  - Port with `lookup`, `store`, and `isCacheable`.
- Create `src/main/java/com/llmgateway/semantic/SemanticCacheLookup.java`
  - Hit/miss lookup record.
- Create `src/main/java/com/llmgateway/semantic/SemanticBypassReason.java`
  - Enum for internal bypass reasons.
- Create `src/main/java/com/llmgateway/semantic/SemanticCacheNamespace.java`
  - Central namespace builder using `tenant:model`.
- Create `src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java`
  - Implements conservative eligibility, namespace lookup/store, threshold filtering, and unsupported shape bypass.
- Create `src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java`
  - Pipeline integration and fail-open behavior.
- Modify `src/test/java/com/llmgateway/pipeline/stage/ExactCacheStageTest.java`
  - Add provider-backed exact write-through tests.
- Create `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`
  - Stage-level tests for hit/miss/bypass/fail-open/write-through.
- Create `src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java`
  - Eligibility and namespace behavior tests.

---

### Task 1: Provider-Backed Response Boundary

**Files:**
- Modify: `src/main/java/com/llmgateway/pipeline/GatewayContext.java`
- Modify: `src/main/java/com/llmgateway/pipeline/stage/ProviderCallStage.java`
- Test: `src/test/java/com/llmgateway/pipeline/stage/ProviderCallStageTest.java`

- [ ] **Step 1: Write failing provider-backed test**

Create `ProviderCallStageTest`:

```java
package com.llmgateway.pipeline.stage;

import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.resilience.ResilientCaller;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderCallStageTest {

    @Test
    void marksProviderBackedOnlyAfterSuccessfulProviderResponse() {
        GatewayContext context = GatewayContext.create(request(), HttpHeaders.EMPTY);
        ProviderCallStage stage = new ProviderCallStage(new StubResilientCaller(Mono.just(Map.of("ok", true))));

        StepVerifier.create(stage.handle(context, ignored -> Mono.empty()))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("ok", true)))
                .verifyComplete();

        assertThat(context.providerBackedResponse()).isTrue();
    }

    @Test
    void doesNotMarkProviderBackedWhenProviderErrors() {
        GatewayContext context = GatewayContext.create(request(), HttpHeaders.EMPTY);
        ProviderCallStage stage = new ProviderCallStage(new StubResilientCaller(Mono.error(new IllegalStateException("fail"))));

        StepVerifier.create(stage.handle(context, ignored -> Mono.empty()))
                .expectErrorMessage("fail")
                .verify();

        assertThat(context.providerBackedResponse()).isFalse();
    }

    private ChatRequest request() {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("hello");
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setMessages(List.of(message));
        request.setTemperature(0.2);
        return request;
    }

    private record StubResilientCaller(Mono<Object> response) implements ResilientCaller {
        @Override
        public Mono<Object> call(GatewayContext context) {
            return response;
        }

        @Override
        public Flux<org.springframework.http.codec.ServerSentEvent<String>> callStream(GatewayContext context) {
            return Flux.empty();
        }
    }
}
```

- [ ] **Step 2: Run provider-backed test to verify RED**

Run:

```bash
mvn -Dtest=ProviderCallStageTest test
```

Expected: compilation fails because `GatewayContext#providerBackedResponse()` does not exist.

- [ ] **Step 3: Implement provider-backed boundary**

In `GatewayContext`, add:

```java
private boolean providerBackedResponse;

public boolean providerBackedResponse() {
    return providerBackedResponse;
}

public void providerBackedResponse(boolean providerBackedResponse) {
    this.providerBackedResponse = providerBackedResponse;
}
```

In `ProviderCallStage#handle`, change to:

```java
return resilientCaller.call(context)
        .map(body -> {
            context.providerBackedResponse(true);
            return GatewayResponse.ok(body);
        });
```

- [ ] **Step 4: Run provider-backed test to verify GREEN**

Run:

```bash
mvn -Dtest=ProviderCallStageTest test
```

Expected: provider-backed tests pass.

---

### Task 2: Exact Cache Provider-Backed Store Boundary

**Files:**
- Modify: `src/main/java/com/llmgateway/pipeline/stage/ExactCacheStage.java`
- Modify: `src/test/java/com/llmgateway/pipeline/stage/ExactCacheStageTest.java`

- [ ] **Step 1: Write failing exact write-through tests**

Add to `ExactCacheStageTest`:

```java
@Test
void storesOnlyProviderBackedSuccessfulResponses() {
    TestExactCache exactCache = new TestExactCache();
    ExactCacheStage stage = new ExactCacheStage(exactCache);
    GatewayChain chain = context -> {
        context.providerBackedResponse(true);
        return Mono.just(GatewayResponse.ok(Map.of("content", "provider")));
    };

    StepVerifier.create(stage.handle(context(), chain))
            .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("content", "provider")))
            .verifyComplete();

    assertThat(exactCache.storeCalls).hasValue(1);
}

@Test
void doesNotStoreSyntheticSuccessfulResponses() {
    TestExactCache exactCache = new TestExactCache();
    ExactCacheStage stage = new ExactCacheStage(exactCache);
    GatewayChain chain = context -> Mono.just(GatewayResponse.ok(Map.of("content", "semantic-hit")));

    StepVerifier.create(stage.handle(context(), chain))
            .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("content", "semantic-hit")))
            .verifyComplete();

    assertThat(exactCache.storeCalls).hasValue(0);
}
```

- [ ] **Step 2: Run exact cache stage test to verify RED**

Run:

```bash
mvn -Dtest=ExactCacheStageTest test
```

Expected: `doesNotStoreSyntheticSuccessfulResponses` fails because exact stage currently stores any 200 response.

- [ ] **Step 3: Implement exact provider-backed store condition**

Change `writeThroughIfSuccessful` in `ExactCacheStage`:

```java
private Mono<GatewayResponse> writeThroughIfSuccessful(String key, GatewayResponse response, GatewayContext context) {
    if (!HttpStatus.OK.equals(response.status()) || !context.providerBackedResponse()) {
        return Mono.just(response);
    }
    return exactCache.store(key, response.body())
            .onErrorResume(ex -> Mono.empty())
            .thenReturn(response);
}
```

Update the call site:

```java
.flatMap(response -> writeThroughIfSuccessful(lookup.key(), response, context))
```

- [ ] **Step 4: Run exact cache stage test to verify GREEN**

Run:

```bash
mvn -Dtest=ExactCacheStageTest test
```

Expected: exact cache stage tests pass.

---

### Task 3: Semantic Cache Core Service

**Files:**
- Create: `src/main/java/com/llmgateway/semantic/SemanticCache.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticCacheLookup.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticBypassReason.java`
- Create: `src/main/java/com/llmgateway/semantic/SemanticCacheNamespace.java`
- Create: `src/main/java/com/llmgateway/semantic/DefaultSemanticCache.java`
- Test: `src/test/java/com/llmgateway/semantic/DefaultSemanticCacheTest.java`

- [ ] **Step 1: Write failing semantic service tests**

Create `DefaultSemanticCacheTest` with tests for:

- semantic disabled is not cacheable;
- high temperature, high top-p, `n > 1`, tools, tool choice, unsupported extra fields bypass;
- tenant/model namespace prevents cross-tenant and cross-model hit;
- lookup hit requires similarity threshold.

Use real `CanonicalPromptRenderer`, `LocalLexicalEmbeddingClient`, and `InMemoryVectorStore` so the tests exercise the actual S1 core.

- [ ] **Step 2: Run semantic service tests to verify RED**

Run:

```bash
mvn -Dtest=DefaultSemanticCacheTest test
```

Expected: compilation fails because semantic service types do not exist.

- [ ] **Step 3: Implement semantic service types**

Implement these APIs:

```java
public interface SemanticCache {
    boolean isCacheable(GatewayContext context);
    Mono<SemanticCacheLookup> lookup(GatewayContext context);
    Mono<Void> store(GatewayContext context, GatewayResponse response);
}

public record SemanticCacheLookup(boolean hit, Object cached, Float similarity) {
    public static SemanticCacheLookup miss() { return new SemanticCacheLookup(false, null, null); }
    public static SemanticCacheLookup hit(Object cached, float similarity) { return new SemanticCacheLookup(true, cached, similarity); }
}

public enum SemanticBypassReason {
    DISABLED,
    CACHE_OFF,
    STREAM,
    MISSING_TEMPERATURE,
    HIGH_TEMPERATURE,
    HIGH_TOP_P,
    MULTIPLE_N,
    TOOLS_PRESENT,
    TOOL_CHOICE_PRESENT,
    UNSUPPORTED_EXTRA_FIELD,
    UNSUPPORTED_MESSAGE_CONTENT,
    LOOKUP_ERROR
}
```

`SemanticCacheNamespace`:

```java
public final class SemanticCacheNamespace {
    public String namespace(GatewayContext context) {
        String tenant = context.apiKey().map(ApiKeyInfo::tenant).orElse("anonymous");
        return tenant + ":" + context.request().getModel();
    }
}
```

`DefaultSemanticCache` should:

- use `GatewayProperties.Cache.Semantic`;
- reject unsupported shapes before embedding;
- render prompt with `CanonicalPromptRenderer`;
- embed with configured embedding model;
- search namespace with configured top-k;
- return top result only when similarity >= threshold;
- store only provider-backed response bodies with TTL and metadata.

- [ ] **Step 4: Run semantic service tests to verify GREEN**

Run:

```bash
mvn -Dtest=DefaultSemanticCacheTest test
```

Expected: semantic service tests pass.

---

### Task 4: Semantic Cache Pipeline Stage

**Files:**
- Create: `src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java`
- Test: `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`

- [ ] **Step 1: Write failing semantic stage tests**

Create `SemanticCacheStageTest` with focused fake `SemanticCache` implementations. Cover:

- semantic hit returns cached response and does not call provider;
- semantic miss calls provider and stores on provider-backed 200;
- semantic lookup error fail-opens to provider and does not store semantic;
- semantic store error still returns provider response;
- `x-gateway-cache: off` bypasses lookup and store;
- semantic bypass calls provider.

- [ ] **Step 2: Run semantic stage tests to verify RED**

Run:

```bash
mvn -Dtest=SemanticCacheStageTest test
```

Expected: compilation fails because `SemanticCacheStage` does not exist.

- [ ] **Step 3: Implement semantic cache stage**

Implement `SemanticCacheStage @Order(300)`:

```java
@Component
@Order(300)
public class SemanticCacheStage implements GatewayStage {
    private static final String CACHE_CONTROL_HEADER = "x-gateway-cache";
    private static final String CACHE_OFF = "off";

    private final SemanticCache semanticCache;

    public SemanticCacheStage(SemanticCache semanticCache) {
        this.semanticCache = semanticCache;
    }

    @Override
    public Mono<GatewayResponse> handle(GatewayContext context, GatewayChain chain) {
        if (cacheOff(context)) {
            return chain.next(context);
        }
        if (!semanticCache.isCacheable(context)) {
            context.cacheStatus("SEMANTIC_BYPASS");
            return chain.next(context);
        }
        return semanticCache.lookup(context)
                .onErrorResume(ex -> {
                    context.cacheStatus("SEMANTIC_BYPASS");
                    context.semanticBypassReason(SemanticBypassReason.LOOKUP_ERROR.name());
                    return Mono.just(SemanticCacheLookup.miss());
                })
                .flatMap(lookup -> {
                    if (lookup.hit()) {
                        context.cacheStatus("SEMANTIC_HIT");
                        return Mono.just(GatewayResponse.ok(lookup.cached()));
                    }
                    context.cacheStatus("SEMANTIC_MISS");
                    return chain.next(context)
                            .flatMap(response -> writeThrough(context, response));
                });
    }

    private Mono<GatewayResponse> writeThrough(GatewayContext context, GatewayResponse response) {
        if (!HttpStatus.OK.equals(response.status()) || !context.providerBackedResponse()) {
            return Mono.just(response);
        }
        return semanticCache.store(context, response)
                .onErrorResume(ex -> Mono.empty())
                .thenReturn(response);
    }

    private boolean cacheOff(GatewayContext context) {
        return CACHE_OFF.equalsIgnoreCase(context.requestHeaders().getFirst(CACHE_CONTROL_HEADER));
    }
}
```

- [ ] **Step 4: Run semantic stage tests to verify GREEN**

Run:

```bash
mvn -Dtest=SemanticCacheStageTest test
```

Expected: semantic stage tests pass.

---

### Task 5: Cross-Stage Pipeline Boundary Tests

**Files:**
- Modify: `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`
- Modify: `src/test/java/com/llmgateway/pipeline/stage/ExactCacheStageTest.java`

- [ ] **Step 1: Add integration-style stage tests**

Add tests that compose `ExactCacheStage` and `SemanticCacheStage` manually:

- exact hit does not call semantic lookup/store/provider;
- semantic hit does not exact-store;
- repeated same request with semantic hit remains semantic hit, not exact hit;
- `x-gateway-cache: off` bypasses exact lookup/store and semantic lookup/store.

- [ ] **Step 2: Run combined stage tests**

Run:

```bash
mvn -Dtest=ExactCacheStageTest,SemanticCacheStageTest test
```

Expected: all exact/semantic stage tests pass.

---

### Task 6: Full Verification And Commit

**Files:**
- All S2 files.

- [ ] **Step 1: Run focused S2 tests**

Run:

```bash
mvn -Dtest=ProviderCallStageTest,ExactCacheStageTest,DefaultSemanticCacheTest,SemanticCacheStageTest test
```

Expected: all focused S2 tests pass.

- [ ] **Step 2: Run full regression**

Run:

```bash
mvn test
```

Expected: all tests pass with 0 failures and 0 errors.

- [ ] **Step 3: Check diff hygiene**

Run:

```bash
git diff --check
git status --short
```

Expected: no whitespace errors; status shows only S2 plan, S2 source, and S2 tests.

- [ ] **Step 4: Commit S2**

Run:

```bash
git add docs/superpowers/plans/2026-07-06-semantic-cache-s2.md \
  src/main/java/com/llmgateway/pipeline/GatewayContext.java \
  src/main/java/com/llmgateway/pipeline/stage/ProviderCallStage.java \
  src/main/java/com/llmgateway/pipeline/stage/ExactCacheStage.java \
  src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java \
  src/main/java/com/llmgateway/semantic \
  src/test/java/com/llmgateway/pipeline/stage \
  src/test/java/com/llmgateway/semantic
git commit -m "feat: integrate semantic cache pipeline"
```

Expected: one S2 implementation commit on `codex/semantic-cache-s2`.

---

## Self-Review

- Spec coverage: provider-backed boundary, exact write-through guard, semantic stage hit/miss/bypass/fail-open, global cache-off, conservative eligibility, namespace isolation, and full verification are covered.
- Deferred scope: S3 cost/metrics/logging, S4 demo/benchmark/Grafana, and S5 real adapters remain out of scope.
- Type consistency: plan consistently uses `SemanticCache`, `SemanticCacheLookup`, `SemanticBypassReason`, `SemanticCacheNamespace`, and `providerBackedResponse`.
