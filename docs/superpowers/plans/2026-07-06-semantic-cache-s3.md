# Semantic Cache S3 Observability And Cost Contract Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Establish the semantic cache observability and cost contract so metrics, request logs, response headers, and cost calculations consistently distinguish cache-served, provider-backed, actual cost, and estimated saved cost.

**Architecture:** Add a lightweight `GatewayObservationSnapshot` derived from `GatewayContext` and use it as the shared semantic contract for cost, telemetry, request logs, and response headers. Extend provider lifecycle state in `GatewayContext`, keep S2 cache pipeline behavior intact, and record semantic decisions/errors without adding Grafana dashboards or real vector adapters in this phase.

**Tech Stack:** Java 21, Spring WebFlux/Reactor `Mono`, Micrometer `MeterRegistry`, JUnit 5, AssertJ, Reactor Test, Maven.

---

## File Structure

- Create `src/main/java/com/llmgateway/observability/CacheStatuses.java`
  - Central status constants and helpers for cache-served decisions.
- Create `src/main/java/com/llmgateway/observability/SemanticCacheStatus.java`
  - Semantic stage decision enum: `NONE`, `HIT`, `MISS`, `BYPASS`.
- Create `src/main/java/com/llmgateway/observability/ServedBy.java`
  - Response service source enum: `CACHE`, `PROVIDER`, `COALESCED`, `ERROR`, `NONE`.
- Create `src/main/java/com/llmgateway/observability/CostBasis.java`
  - Cost basis enum: `PROVIDER_USAGE`, `EXACT_CACHED_USAGE`, `SEMANTIC_COUNTERFACTUAL`, `COALESCED_LEADER_USAGE`, `NOT_AVAILABLE`.
- Create `src/main/java/com/llmgateway/observability/GatewayObservationSnapshot.java`
  - Immutable observation contract shared by telemetry, cost, logs, and headers.
- Create `src/main/java/com/llmgateway/observability/GatewayObservationFactory.java`
  - Derives the snapshot from `GatewayContext` plus response status.
- Create `src/main/java/com/llmgateway/cost/CostObservation.java`
  - Cost result with actual cost, saved cost, pricing provider, basis, and not-calculated reason.
- Modify `src/main/java/com/llmgateway/pipeline/GatewayContext.java`
  - Add `providerCallAttempted`, `actualUpstreamProvider`, `semanticLookupResult`, and `semanticStoreResult`.
- Modify `src/main/java/com/llmgateway/resilience/DefaultResilientCaller.java`
  - Mark provider attempts and successful actual upstream provider.
- Modify `src/main/java/com/llmgateway/pipeline/stage/ProviderCallStage.java`
  - Keep `providerBackedResponse=true` on successful provider response.
- Modify `src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java`
  - Set semantic lookup/store result fields and record lookup/store error state without changing fail-open behavior.
- Modify `src/main/java/com/llmgateway/cost/GatewayCostService.java`
  - Calculate actual cost vs estimated saved cost from `GatewayObservationSnapshot`.
- Modify `src/main/java/com/llmgateway/observability/GatewayTelemetry.java`
  - Use snapshots for provider tag, semantic decision/error metrics, cost metrics, and logs.
- Modify `src/main/java/com/llmgateway/observability/RequestLog.java`
  - Add semantic/provider/cost contract fields.
- Modify `src/main/java/com/llmgateway/observability/AsyncRequestLogService.java`
  - Include new request log fields in structured log output.
- Modify `src/main/java/com/llmgateway/pipeline/GatewayResponseHeaderFactory.java`
  - Add served-by and semantic headers; only expose provider header for provider-backed responses.
- Create `src/test/java/com/llmgateway/observability/GatewayObservationSnapshotTest.java`
  - Snapshot derivation contract tests.
- Modify `src/test/java/com/llmgateway/cost/GatewayCostServiceTest.java`
  - Actual vs estimated saved cost tests.
- Modify `src/test/java/com/llmgateway/observability/GatewayTelemetryTest.java`
  - Semantic metrics, cost metric tags, and request log contract tests.
- Modify `src/test/java/com/llmgateway/pipeline/GatewayResponseHeaderFactoryTest.java`
  - Header contract tests.
- Create `src/test/java/com/llmgateway/observability/GatewayObservabilityContractTest.java`
  - Cross-component consistency tests for semantic hit/miss/bypass.

---

### Task 1: Observation Snapshot Contract

**Files:**
- Create: `src/main/java/com/llmgateway/observability/CacheStatuses.java`
- Create: `src/main/java/com/llmgateway/observability/SemanticCacheStatus.java`
- Create: `src/main/java/com/llmgateway/observability/ServedBy.java`
- Create: `src/main/java/com/llmgateway/observability/CostBasis.java`
- Create: `src/main/java/com/llmgateway/observability/GatewayObservationSnapshot.java`
- Create: `src/main/java/com/llmgateway/observability/GatewayObservationFactory.java`
- Test: `src/test/java/com/llmgateway/observability/GatewayObservationSnapshotTest.java`

- [ ] **Step 1: Write failing snapshot tests**

Create `GatewayObservationSnapshotTest` with these tests:

```java
package com.llmgateway.observability;

import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.router.RoutingDecision;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayObservationSnapshotTest {

    private final GatewayObservationFactory factory = new GatewayObservationFactory();

    @Test
    void exactHitIsCacheServedWithoutSemanticParticipation() {
        GatewayContext context = context();
        context.cacheStatus("HIT");
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.cacheServed()).isTrue();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.NONE);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.CACHE);
        assertThat(snapshot.providerCallAttempted()).isFalse();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.pricingProvider()).isEqualTo("deepseek");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.EXACT_CACHED_USAGE);
        assertThat(snapshot.savedCostEstimated()).isTrue();
    }

    @Test
    void semanticHitIsCacheServedWithCounterfactualCostBasis() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.cacheServed()).isTrue();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.HIT);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.CACHE);
        assertThat(snapshot.providerCallAttempted()).isFalse();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.routedProvider()).isEqualTo("deepseek");
        assertThat(snapshot.actualUpstreamProvider()).isNull();
        assertThat(snapshot.pricingProvider()).isEqualTo("deepseek");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.SEMANTIC_COUNTERFACTUAL);
        assertThat(snapshot.savedCostEstimated()).isTrue();
    }

    @Test
    void semanticMissProviderSuccessIsProviderServed() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("openai");
        context.routingDecision(decision("deepseek", "openai"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.cacheServed()).isFalse();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.MISS);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.PROVIDER);
        assertThat(snapshot.providerCallAttempted()).isTrue();
        assertThat(snapshot.providerBackedResponse()).isTrue();
        assertThat(snapshot.routedProvider()).isEqualTo("deepseek");
        assertThat(snapshot.actualUpstreamProvider()).isEqualTo("openai");
        assertThat(snapshot.pricingProvider()).isEqualTo("openai");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.PROVIDER_USAGE);
        assertThat(snapshot.savedCostEstimated()).isFalse();
    }

    @Test
    void semanticBypassProviderFailureIsErrorServed() {
        GatewayContext context = context();
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.providerCallAttempted(true);
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 502);

        assertThat(snapshot.cacheServed()).isFalse();
        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.BYPASS);
        assertThat(snapshot.semanticBypassReason()).isEqualTo("HIGH_TEMPERATURE");
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.ERROR);
        assertThat(snapshot.providerCallAttempted()).isTrue();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.pricingProvider()).isEqualTo("deepseek");
        assertThat(snapshot.costBasis()).isEqualTo(CostBasis.NOT_AVAILABLE);
    }

    @Test
    void cacheOffDoesNotCountAsSemanticDecision() {
        GatewayContext context = context();
        context.cacheStatus("BYPASS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");
        context.routingDecision(decision("deepseek"));

        GatewayObservationSnapshot snapshot = factory.snapshot(context, 200);

        assertThat(snapshot.semanticCacheStatus()).isEqualTo(SemanticCacheStatus.NONE);
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.PROVIDER);
        assertThat(snapshot.cacheServed()).isFalse();
    }

    private GatewayContext context() {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        return GatewayContext.create(request, HttpHeaders.EMPTY);
    }

    private RoutingDecision decision(String primaryName, String... fallbacks) {
        GatewayProperties.Provider primary = provider(primaryName);
        return new RoutingDecision(
                primary,
                java.util.Arrays.stream(fallbacks).map(this::provider).toList(),
                "model-alias");
    }

    private GatewayProperties.Provider provider(String name) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(name);
        provider.setModels(List.of("deepseek-chat"));
        provider.setBaseUrl("https://api.example.com");
        return provider;
    }
}
```

- [ ] **Step 2: Run snapshot test to verify RED**

Run:

```bash
mvn -Dtest=GatewayObservationSnapshotTest test
```

Expected: compilation fails because observation snapshot types do not exist.

- [ ] **Step 3: Implement observation types**

Create `CacheStatuses`:

```java
package com.llmgateway.observability;

public final class CacheStatuses {

    public static final String BYPASS = "BYPASS";
    public static final String HIT = "HIT";
    public static final String MISS = "MISS";
    public static final String COALESCED = "COALESCED";
    public static final String SEMANTIC_HIT = "SEMANTIC_HIT";
    public static final String SEMANTIC_MISS = "SEMANTIC_MISS";
    public static final String SEMANTIC_BYPASS = "SEMANTIC_BYPASS";

    private CacheStatuses() {
    }

    public static boolean cacheServed(String status) {
        return HIT.equals(status) || COALESCED.equals(status) || SEMANTIC_HIT.equals(status);
    }
}
```

Create enums:

```java
package com.llmgateway.observability;

public enum SemanticCacheStatus {
    NONE,
    HIT,
    MISS,
    BYPASS
}
```

```java
package com.llmgateway.observability;

public enum ServedBy {
    CACHE,
    PROVIDER,
    COALESCED,
    ERROR,
    NONE
}
```

```java
package com.llmgateway.observability;

public enum CostBasis {
    PROVIDER_USAGE,
    EXACT_CACHED_USAGE,
    SEMANTIC_COUNTERFACTUAL,
    COALESCED_LEADER_USAGE,
    NOT_AVAILABLE
}
```

Create `GatewayObservationSnapshot`:

```java
package com.llmgateway.observability;

public record GatewayObservationSnapshot(
        String cacheStatus,
        SemanticCacheStatus semanticCacheStatus,
        String semanticBypassReason,
        ServedBy servedBy,
        boolean cacheServed,
        boolean providerCallAttempted,
        boolean providerBackedResponse,
        String routedProvider,
        String actualUpstreamProvider,
        String pricingProvider,
        String pricingModel,
        CostBasis costBasis,
        boolean savedCostEstimated
) {
}
```

Create `GatewayObservationFactory`:

```java
package com.llmgateway.observability;

import com.llmgateway.pipeline.GatewayContext;
import org.springframework.stereotype.Component;

@Component
public class GatewayObservationFactory {

    public GatewayObservationSnapshot snapshot(GatewayContext context, int status) {
        String cacheStatus = context.cacheStatus();
        SemanticCacheStatus semanticStatus = semanticStatus(context);
        boolean cacheServed = CacheStatuses.cacheServed(cacheStatus);
        boolean providerBacked = context.providerBackedResponse();
        String routedProvider = context.routingDecision()
                .map(decision -> decision.primary().getName())
                .orElse(null);
        String actualProvider = context.actualUpstreamProvider()
                .or(() -> context.providerBackedResponse() ? context.upstreamProvider() : java.util.Optional.empty())
                .orElse(null);
        ServedBy servedBy = servedBy(status, cacheStatus, cacheServed, providerBacked);
        String pricingProvider = cacheServed ? routedProvider : firstNonNull(actualProvider, routedProvider);

        return new GatewayObservationSnapshot(
                cacheStatus,
                semanticStatus,
                context.semanticBypassReason().orElse(null),
                servedBy,
                cacheServed,
                context.providerCallAttempted(),
                providerBacked,
                routedProvider,
                actualProvider,
                pricingProvider,
                context.request().getModel(),
                costBasis(cacheStatus, cacheServed, providerBacked),
                cacheServed);
    }

    private SemanticCacheStatus semanticStatus(GatewayContext context) {
        return context.semanticCacheStatus()
                .map(value -> switch (value) {
                    case "HIT" -> SemanticCacheStatus.HIT;
                    case "MISS" -> SemanticCacheStatus.MISS;
                    case "BYPASS" -> SemanticCacheStatus.BYPASS;
                    default -> SemanticCacheStatus.NONE;
                })
                .orElse(SemanticCacheStatus.NONE);
    }

    private ServedBy servedBy(int status, String cacheStatus, boolean cacheServed, boolean providerBacked) {
        if (status >= 400) {
            return ServedBy.ERROR;
        }
        if (CacheStatuses.COALESCED.equals(cacheStatus)) {
            return ServedBy.COALESCED;
        }
        if (cacheServed) {
            return ServedBy.CACHE;
        }
        if (providerBacked) {
            return ServedBy.PROVIDER;
        }
        return ServedBy.NONE;
    }

    private CostBasis costBasis(String cacheStatus, boolean cacheServed, boolean providerBacked) {
        if (CacheStatuses.HIT.equals(cacheStatus)) {
            return CostBasis.EXACT_CACHED_USAGE;
        }
        if (CacheStatuses.COALESCED.equals(cacheStatus)) {
            return CostBasis.COALESCED_LEADER_USAGE;
        }
        if (CacheStatuses.SEMANTIC_HIT.equals(cacheStatus)) {
            return CostBasis.SEMANTIC_COUNTERFACTUAL;
        }
        if (!cacheServed && providerBacked) {
            return CostBasis.PROVIDER_USAGE;
        }
        return CostBasis.NOT_AVAILABLE;
    }

    private String firstNonNull(String first, String second) {
        return first != null ? first : second;
    }
}
```

- [ ] **Step 4: Add missing context fields**

In `GatewayContext`, add fields and methods used by the snapshot:

```java
private boolean providerCallAttempted;
private String actualUpstreamProvider;
private String semanticLookupResult;
private String semanticStoreResult;

public boolean providerCallAttempted() {
    return providerCallAttempted;
}

public void providerCallAttempted(boolean providerCallAttempted) {
    this.providerCallAttempted = providerCallAttempted;
}

public Optional<String> actualUpstreamProvider() {
    return Optional.ofNullable(actualUpstreamProvider);
}

public void actualUpstreamProvider(String actualUpstreamProvider) {
    this.actualUpstreamProvider = actualUpstreamProvider;
}

public Optional<String> semanticLookupResult() {
    return Optional.ofNullable(semanticLookupResult);
}

public void semanticLookupResult(String semanticLookupResult) {
    this.semanticLookupResult = semanticLookupResult;
}

public Optional<String> semanticStoreResult() {
    return Optional.ofNullable(semanticStoreResult);
}

public void semanticStoreResult(String semanticStoreResult) {
    this.semanticStoreResult = semanticStoreResult;
}
```

- [ ] **Step 5: Run snapshot test to verify GREEN**

Run:

```bash
mvn -Dtest=GatewayObservationSnapshotTest test
```

Expected: 5 tests pass.

---

### Task 2: Provider Lifecycle State

**Files:**
- Modify: `src/main/java/com/llmgateway/resilience/DefaultResilientCaller.java`
- Modify: `src/test/java/com/llmgateway/resilience/DefaultResilientCallerTest.java`
- Modify: `src/main/java/com/llmgateway/pipeline/stage/SemanticCacheStage.java`
- Modify: `src/test/java/com/llmgateway/pipeline/stage/SemanticCacheStageTest.java`

- [ ] **Step 1: Write failing provider lifecycle tests**

Add to `DefaultResilientCallerTest`:

```java
@Test
void marksProviderAttemptedAndActualUpstreamOnlyOnSuccessfulResponse() {
    GatewayContext context = context(request("deepseek-chat"));
    ProviderClient primary = providerClient("deepseek", Mono.just(Map.of("ok", true)));
    DefaultResilientCaller caller = caller(primary);

    StepVerifier.create(caller.call(context))
            .assertNext(body -> assertThat(body).isEqualTo(Map.of("ok", true)))
            .verifyComplete();

    assertThat(context.providerCallAttempted()).isTrue();
    assertThat(context.upstreamProvider()).contains("deepseek");
    assertThat(context.actualUpstreamProvider()).contains("deepseek");
}

@Test
void marksAttemptedButNotActualUpstreamWhenProviderFails() {
    GatewayContext context = context(request("deepseek-chat"));
    ProviderClient primary = providerClient("deepseek", Mono.error(new ProviderException("failed", 502, "bad_gateway")));
    DefaultResilientCaller caller = caller(primary);

    StepVerifier.create(caller.call(context))
            .expectError(ProviderException.class)
            .verify();

    assertThat(context.providerCallAttempted()).isTrue();
    assertThat(context.upstreamProvider()).contains("deepseek");
    assertThat(context.actualUpstreamProvider()).isEmpty();
}
```

If helper names differ in the existing file, use the existing `request`, `providerClient`, and `caller` helpers rather than creating new abstractions.

- [ ] **Step 2: Run provider lifecycle tests to verify RED**

Run:

```bash
mvn -Dtest=DefaultResilientCallerTest test
```

Expected: compilation fails because `providerCallAttempted` or `actualUpstreamProvider` is not wired into caller behavior, or assertions fail.

- [ ] **Step 3: Implement provider lifecycle state**

In `DefaultResilientCaller`, immediately before each non-stream provider call attempt:

```java
context.providerCallAttempted(true);
context.upstreamProvider(provider.getName());
```

After the provider response `Mono<Object>` succeeds:

```java
.doOnSuccess(ignored -> context.actualUpstreamProvider(provider.getName()))
```

For stream calls, apply the same attempted/actual behavior around stream setup:

```java
context.providerCallAttempted(true);
context.upstreamProvider(provider.getName());
context.actualUpstreamProvider(provider.getName());
```

Only set `actualUpstreamProvider` when the stream publisher is returned by a selected provider; stream terminal failure semantics remain handled by telemetry.

- [ ] **Step 4: Write failing semantic result tests**

Add to `SemanticCacheStageTest`:

```java
@Test
void recordsSemanticLookupAndStoreResultsOnMissAndStoreSuccess() {
    TestSemanticCache semanticCache = TestSemanticCache.miss();
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
            .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
            .verifyComplete();

    assertThat(context.semanticLookupResult()).contains("MISS");
    assertThat(context.semanticStoreResult()).contains("SUCCESS");
}

@Test
void recordsSemanticStoreFailureWithoutChangingMissDecision() {
    TestSemanticCache semanticCache = TestSemanticCache.storeError();
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
            .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
            .verifyComplete();

    assertThat(context.cacheStatus()).isEqualTo("SEMANTIC_MISS");
    assertThat(context.semanticLookupResult()).contains("MISS");
    assertThat(context.semanticStoreResult()).contains("FAILED");
}

@Test
void recordsSemanticLookupErrorAsBypassResult() {
    TestSemanticCache semanticCache = TestSemanticCache.lookupError();
    SemanticCacheStage stage = new SemanticCacheStage(semanticCache);
    AtomicInteger providerCalls = new AtomicInteger();
    GatewayContext context = context();

    StepVerifier.create(stage.handle(context, providerChain(providerCalls)))
            .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("answer", "provider")))
            .verifyComplete();

    assertThat(context.semanticLookupResult()).contains("ERROR");
    assertThat(context.semanticStoreResult()).contains("SKIPPED");
}
```

- [ ] **Step 5: Run semantic stage tests to verify RED**

Run:

```bash
mvn -Dtest=SemanticCacheStageTest test
```

Expected: new assertions fail because semantic lookup/store result fields are not set.

- [ ] **Step 6: Implement semantic lookup/store results**

In `SemanticCacheStage`:

```java
if (cacheOff(context)) {
    context.semanticLookupResult("SKIPPED");
    context.semanticStoreResult("SKIPPED");
    return chain.next(context);
}
if (!semanticCache.isCacheable(context)) {
    if (semanticEnabledButBypassed(context)) {
        markBypass(context);
        context.semanticLookupResult("BYPASS");
    } else {
        context.semanticLookupResult("SKIPPED");
    }
    context.semanticStoreResult("SKIPPED");
    return chain.next(context);
}
```

In lookup handling:

```java
if (signal.isOnError()) {
    context.semanticLookupResult("ERROR");
    context.semanticStoreResult("SKIPPED");
    context.semanticBypassReason(SemanticBypassReason.LOOKUP_ERROR.name());
    markBypass(context);
    return chain.next(context);
}
if (lookup != null && lookup.hit()) {
    context.semanticLookupResult("HIT");
    context.semanticStoreResult("SKIPPED");
    context.cacheStatus(STATUS_HIT);
    context.semanticCacheStatus("HIT");
    return Mono.just(GatewayResponse.ok(lookup.cached()));
}
context.semanticLookupResult("MISS");
```

In `writeThrough`:

```java
if (!HttpStatus.OK.equals(response.status()) || !context.providerBackedResponse()) {
    context.semanticStoreResult("SKIPPED");
    return Mono.just(response);
}
return semanticCache.store(context, response)
        .doOnSuccess(ignored -> context.semanticStoreResult("SUCCESS"))
        .onErrorResume(ex -> {
            context.semanticStoreResult("FAILED");
            return Mono.empty();
        })
        .thenReturn(response);
```

- [ ] **Step 7: Run lifecycle-focused tests to verify GREEN**

Run:

```bash
mvn -Dtest=DefaultResilientCallerTest,SemanticCacheStageTest test
```

Expected: provider lifecycle and semantic result tests pass.

---

### Task 3: Cost Observation Contract

**Files:**
- Create: `src/main/java/com/llmgateway/cost/CostObservation.java`
- Modify: `src/main/java/com/llmgateway/cost/GatewayCostService.java`
- Modify: `src/test/java/com/llmgateway/cost/GatewayCostServiceTest.java`

- [ ] **Step 1: Write failing cost contract tests**

Add to `GatewayCostServiceTest`:

```java
@Test
void calculatesEstimatedSavedCostForSemanticHitWithoutActualProviderCost() {
    GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(primary);
    GatewayContext context = context(primary, "SEMANTIC_HIT");
    context.semanticCacheStatus("HIT");

    assertThat(costService.calculate(context, responseBody(100, 50)))
            .hasValueSatisfying(cost -> {
                assertThat(cost.pricedProvider()).isEqualTo("deepseek");
                assertThat(cost.costUsd()).isZero();
                assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
            });

    GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);
    assertThat(costService.observe(snapshot, responseBody(100, 50)))
            .hasValueSatisfying(cost -> {
                assertThat(cost.actualCostCalculated()).isFalse();
                assertThat(cost.savedCostCalculated()).isTrue();
                assertThat(cost.savedCostEstimated()).isTrue();
                assertThat(cost.costBasis()).isEqualTo(CostBasis.SEMANTIC_COUNTERFACTUAL);
                assertThat(cost.pricingProvider()).isEqualTo("deepseek");
                assertThat(cost.costUsd()).isZero();
                assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
            });
}

@Test
void semanticHitWithUsageInCachedBodyNeverCountsAsActualCost() {
    GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(primary);
    GatewayContext context = context(primary, "SEMANTIC_HIT");
    context.semanticCacheStatus("HIT");
    context.providerBackedResponse(false);

    GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);

    assertThat(costService.observe(snapshot, responseBody(100, 50)))
            .hasValueSatisfying(cost -> {
                assertThat(cost.actualCostCalculated()).isFalse();
                assertThat(cost.savedCostCalculated()).isTrue();
                assertThat(cost.costUsd()).isZero();
                assertThat(cost.savedUsd()).isCloseTo(0.002, within(1.0e-12));
            });
}

@Test
void semanticMissRequiresProviderBackedResponseForActualCost() {
    GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(primary);
    GatewayContext context = context(primary, "SEMANTIC_MISS");
    context.semanticCacheStatus("MISS");
    context.providerCallAttempted(true);

    GatewayObservationSnapshot failureSnapshot = new GatewayObservationFactory().snapshot(context, 502);
    assertThat(costService.observe(failureSnapshot, responseBody(100, 50)))
            .hasValueSatisfying(cost -> {
                assertThat(cost.actualCostCalculated()).isFalse();
                assertThat(cost.savedCostCalculated()).isFalse();
                assertThat(cost.notCalculatedReason()).isEqualTo("PROVIDER_NOT_BACKED");
            });

    context.providerBackedResponse(true);
    context.actualUpstreamProvider("deepseek");
    GatewayObservationSnapshot successSnapshot = new GatewayObservationFactory().snapshot(context, 200);
    assertThat(costService.observe(successSnapshot, responseBody(100, 50)))
            .hasValueSatisfying(cost -> {
                assertThat(cost.actualCostCalculated()).isTrue();
                assertThat(cost.savedCostCalculated()).isFalse();
                assertThat(cost.costUsd()).isCloseTo(0.002, within(1.0e-12));
                assertThat(cost.savedUsd()).isZero();
            });
}

@Test
void semanticBypassProviderSuccessCountsActualCost() {
    GatewayProperties.Provider primary = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(primary);
    GatewayContext context = context(primary, "SEMANTIC_BYPASS");
    context.semanticCacheStatus("BYPASS");
    context.semanticBypassReason("HIGH_TEMPERATURE");
    context.providerCallAttempted(true);
    context.providerBackedResponse(true);
    context.actualUpstreamProvider("deepseek");

    GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);

    assertThat(costService.observe(snapshot, responseBody(100, 50)))
            .hasValueSatisfying(cost -> {
                assertThat(cost.actualCostCalculated()).isTrue();
                assertThat(cost.costUsd()).isCloseTo(0.002, within(1.0e-12));
                assertThat(cost.savedUsd()).isZero();
                assertThat(cost.costBasis()).isEqualTo(CostBasis.PROVIDER_USAGE);
            });
}
```

Add imports:

```java
import com.llmgateway.observability.CostBasis;
import com.llmgateway.observability.GatewayObservationFactory;
import com.llmgateway.observability.GatewayObservationSnapshot;
```

- [ ] **Step 2: Run cost tests to verify RED**

Run:

```bash
mvn -Dtest=GatewayCostServiceTest test
```

Expected: compilation fails because `CostObservation` and `GatewayCostService#observe` do not exist, or semantic hit cost semantics are wrong.

- [ ] **Step 3: Implement `CostObservation`**

Create:

```java
package com.llmgateway.cost;

import com.llmgateway.observability.CostBasis;

public record CostObservation(
        UsageRecord usage,
        String pricingProvider,
        String pricingModel,
        double costUsd,
        double savedUsd,
        boolean actualCostCalculated,
        boolean savedCostCalculated,
        boolean savedCostEstimated,
        CostBasis costBasis,
        String notCalculatedReason
) {
}
```

- [ ] **Step 4: Implement snapshot-based cost calculation**

In `GatewayCostService`, add:

```java
public Optional<CostObservation> observe(GatewayObservationSnapshot snapshot, Object responseBody) {
    Optional<UsageRecord> usage = extractUsage(responseBody);
    if (snapshot.cacheServed()) {
        if (usage.isEmpty()) {
            return Optional.of(notCalculated(snapshot, "NO_USAGE"));
        }
        return costFromUsage(snapshot, usage.get(), false, true);
    }
    if (!snapshot.providerBackedResponse()) {
        return Optional.of(notCalculated(snapshot, "PROVIDER_NOT_BACKED"));
    }
    if (usage.isEmpty()) {
        return Optional.of(notCalculated(snapshot, "NO_USAGE"));
    }
    return costFromUsage(snapshot, usage.get(), true, false);
}

public Optional<CostObservation> observe(GatewayObservationSnapshot snapshot, UsageRecord usage) {
    if (snapshot.cacheServed()) {
        return costFromUsage(snapshot, usage, false, true);
    }
    if (!snapshot.providerBackedResponse()) {
        return Optional.of(notCalculated(snapshot, "PROVIDER_NOT_BACKED"));
    }
    return costFromUsage(snapshot, usage, true, false);
}
```

Add helper methods:

```java
private Optional<CostObservation> costFromUsage(
        GatewayObservationSnapshot snapshot,
        UsageRecord usage,
        boolean actualCost,
        boolean savedCost) {
    Optional<GatewayProperties.Provider> provider = pricedProvider(snapshot);
    if (provider.isEmpty()) {
        return Optional.of(notCalculated(snapshot, "NO_PRICING_PROVIDER"));
    }
    GatewayProperties.Pricing pricing = provider.get().getPricing().get(snapshot.pricingModel());
    if (pricing == null || !pricing.complete()) {
        return Optional.of(notCalculated(snapshot, "NO_PRICING"));
    }

    double totalCost = usage.inputTokens() / 1000.0 * pricing.getInputPer1k()
            + usage.outputTokens() / 1000.0 * pricing.getOutputPer1k();
    return Optional.of(new CostObservation(
            usage,
            provider.get().getName(),
            snapshot.pricingModel(),
            actualCost ? totalCost : 0.0,
            savedCost ? totalCost : 0.0,
            actualCost,
            savedCost,
            snapshot.savedCostEstimated(),
            snapshot.costBasis(),
            null));
}

private CostObservation notCalculated(GatewayObservationSnapshot snapshot, String reason) {
    return new CostObservation(
            null,
            snapshot.pricingProvider(),
            snapshot.pricingModel(),
            0.0,
            0.0,
            false,
            false,
            false,
            CostBasis.NOT_AVAILABLE,
            reason);
}

private Optional<GatewayProperties.Provider> pricedProvider(GatewayObservationSnapshot snapshot) {
    if (snapshot.pricingProvider() == null) {
        return Optional.empty();
    }
    return properties.getProviders().stream()
            .filter(provider -> provider.getName().equals(snapshot.pricingProvider()))
            .findFirst();
}
```

Update existing `calculate(...)` methods to internally build a snapshot:

```java
GatewayObservationSnapshot snapshot = new GatewayObservationFactory().snapshot(context, 200);
return observe(snapshot, responseBody)
        .filter(cost -> cost.actualCostCalculated() || cost.savedCostCalculated())
        .map(cost -> new CostRecord(
                cost.usage(),
                cost.pricingProvider(),
                cost.costUsd(),
                cost.savedUsd()));
```

For the `UsageRecord` overload, use `observe(snapshot, usage)`.

- [ ] **Step 5: Run cost tests to verify GREEN**

Run:

```bash
mvn -Dtest=GatewayCostServiceTest test
```

Expected: cost tests pass and existing exact hit/coalesced behavior still passes.

---

### Task 4: Telemetry Metrics And Request Log Contract

**Files:**
- Modify: `src/main/java/com/llmgateway/observability/GatewayTelemetry.java`
- Modify: `src/main/java/com/llmgateway/observability/RequestLog.java`
- Modify: `src/main/java/com/llmgateway/observability/AsyncRequestLogService.java`
- Modify: `src/test/java/com/llmgateway/observability/GatewayTelemetryTest.java`

- [ ] **Step 1: Write failing telemetry tests**

Add to `GatewayTelemetryTest`:

```java
@Test
void recordsSemanticHitDecisionSavedCostAndRequestLogContract() {
    GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(provider);
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_HIT");
    context.semanticCacheStatus("HIT");
    context.semanticLookupResult("HIT");
    context.semanticStoreResult("SKIPPED");
    context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

    telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

    assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
            .tags("model", "deepseek-chat", "decision", "hit", "reason", "none")
            .counter()
            .count()).isEqualTo(1);
    assertThat(meterRegistry.find("gateway.cost.saved.usd")
            .tags(
                    "model", "deepseek-chat",
                    "provider", "cache",
                    "pricing_provider", "deepseek",
                    "cache", "SEMANTIC_HIT",
                    "basis", "SEMANTIC_COUNTERFACTUAL")
            .counter()
            .count()).isCloseTo(0.002, within(1.0e-12));
    assertThat(meterRegistry.find("gateway.cost.usd")
            .tags("model", "deepseek-chat", "provider", "cache", "cache", "SEMANTIC_HIT")
            .counter()).isNull();
    assertThat(requestLogService.logs).singleElement()
            .satisfies(log -> {
                assertThat(log.provider()).isEqualTo("cache");
                assertThat(log.cacheStatus()).isEqualTo("SEMANTIC_HIT");
                assertThat(log.semanticCacheStatus()).isEqualTo("HIT");
                assertThat(log.servedBy()).isEqualTo("CACHE");
                assertThat(log.providerCallAttempted()).isFalse();
                assertThat(log.providerBackedResponse()).isFalse();
                assertThat(log.pricingProvider()).isEqualTo("deepseek");
                assertThat(log.savedCostEstimated()).isTrue();
                assertThat(log.costBasis()).isEqualTo("SEMANTIC_COUNTERFACTUAL");
                assertThat(log.costUsd()).isZero();
                assertThat(log.savedUsd()).isCloseTo(0.002, within(1.0e-12));
            });
}

@Test
void recordsSemanticMissDecisionAndActualCostForProviderBackedResponse() {
    GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(provider);
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_MISS");
    context.semanticCacheStatus("MISS");
    context.semanticLookupResult("MISS");
    context.semanticStoreResult("SUCCESS");
    context.providerCallAttempted(true);
    context.providerBackedResponse(true);
    context.actualUpstreamProvider("deepseek");
    context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

    telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

    assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
            .tags("model", "deepseek-chat", "decision", "miss", "reason", "none")
            .counter()
            .count()).isEqualTo(1);
    assertThat(meterRegistry.find("gateway.cost.usd")
            .tags(
                    "model", "deepseek-chat",
                    "provider", "deepseek",
                    "pricing_provider", "deepseek",
                    "cache", "SEMANTIC_MISS",
                    "basis", "PROVIDER_USAGE")
            .counter()
            .count()).isCloseTo(0.002, within(1.0e-12));
    assertThat(requestLogService.logs).singleElement()
            .satisfies(log -> {
                assertThat(log.provider()).isEqualTo("deepseek");
                assertThat(log.semanticCacheStatus()).isEqualTo("MISS");
                assertThat(log.servedBy()).isEqualTo("PROVIDER");
                assertThat(log.providerCallAttempted()).isTrue();
                assertThat(log.providerBackedResponse()).isTrue();
                assertThat(log.actualUpstreamProvider()).isEqualTo("deepseek");
                assertThat(log.costUsd()).isCloseTo(0.002, within(1.0e-12));
                assertThat(log.savedUsd()).isZero();
            });
}

@Test
void recordsSemanticBypassDecisionReasonAndNoSemanticMetricForExactHit() {
    GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
    properties.getProviders().clear();
    properties.getProviders().add(provider);
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_BYPASS");
    context.semanticCacheStatus("BYPASS");
    context.semanticBypassReason("HIGH_TEMPERATURE");
    context.semanticLookupResult("BYPASS");
    context.semanticStoreResult("SKIPPED");
    context.providerCallAttempted(true);
    context.providerBackedResponse(true);
    context.actualUpstreamProvider("deepseek");
    context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));

    telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);

    assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
            .tags("model", "deepseek-chat", "decision", "bypass", "reason", "HIGH_TEMPERATURE")
            .counter()
            .count()).isEqualTo(1);
    assertThat(requestLogService.logs).singleElement()
            .satisfies(log -> {
                assertThat(log.semanticCacheStatus()).isEqualTo("BYPASS");
                assertThat(log.semanticBypassReason()).isEqualTo("HIGH_TEMPERATURE");
                assertThat(log.semanticLookupResult()).isEqualTo("BYPASS");
                assertThat(log.semanticStoreResult()).isEqualTo("SKIPPED");
            });

    GatewayContext exactHit = context();
    exactHit.cacheStatus("HIT");
    exactHit.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));
    telemetry.recordNonStream(exactHit, GatewayResponse.ok(responseBody(100, 50)), null);

    assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
            .tags("model", "deepseek-chat", "decision", "none", "reason", "none")
            .counter()).isNull();
}

@Test
void recordsSemanticLookupAndStoreErrorsSeparately() {
    GatewayContext lookupError = context();
    lookupError.cacheStatus("SEMANTIC_BYPASS");
    lookupError.semanticCacheStatus("BYPASS");
    lookupError.semanticBypassReason("LOOKUP_ERROR");
    lookupError.semanticLookupResult("ERROR");
    lookupError.semanticStoreResult("SKIPPED");

    telemetry.recordNonStream(lookupError, 200, null);

    assertThat(meterRegistry.find("gateway.semantic.cache.errors")
            .tags("model", "deepseek-chat", "operation", "lookup")
            .counter()
            .count()).isEqualTo(1);

    GatewayContext storeError = context();
    storeError.cacheStatus("SEMANTIC_MISS");
    storeError.semanticCacheStatus("MISS");
    storeError.semanticLookupResult("MISS");
    storeError.semanticStoreResult("FAILED");

    telemetry.recordNonStream(storeError, 200, null);

    assertThat(meterRegistry.find("gateway.semantic.cache.errors")
            .tags("model", "deepseek-chat", "operation", "store")
            .counter()
            .count()).isEqualTo(1);
}
```

- [ ] **Step 2: Run telemetry tests to verify RED**

Run:

```bash
mvn -Dtest=GatewayTelemetryTest test
```

Expected: compilation fails because `RequestLog` fields are missing and telemetry metrics are not emitted.

- [ ] **Step 3: Extend `RequestLog`**

Change record to:

```java
public record RequestLog(
        String requestId,
        String keyId,
        String tenant,
        String model,
        String provider,
        String cacheStatus,
        String semanticCacheStatus,
        String semanticBypassReason,
        String servedBy,
        boolean providerCallAttempted,
        boolean providerBackedResponse,
        String routedProvider,
        String actualUpstreamProvider,
        String pricingProvider,
        int status,
        int inputTokens,
        int outputTokens,
        double costUsd,
        double savedUsd,
        boolean savedCostEstimated,
        String costBasis,
        String costNotCalculatedReason,
        String semanticLookupResult,
        String semanticStoreResult,
        long latencyMillis,
        Instant createdAt
) {
}
```

- [ ] **Step 4: Update async request log output**

In `AsyncRequestLogService`, include the new fields in the log template and arguments:

```java
"request_log requestId={} keyId={} tenant={} model={} provider={} cache={} semanticCache={} semanticReason={} servedBy={} providerAttempted={} providerBacked={} routedProvider={} actualProvider={} pricingProvider={} status={} inputTokens={} outputTokens={} costUsd={} savedUsd={} savedEstimated={} costBasis={} costNotCalculatedReason={} semanticLookup={} semanticStore={} latencyMs={}"
```

Use the matching `requestLog` accessors in the same order.

- [ ] **Step 5: Update `GatewayTelemetry` to use snapshots**

Inject `GatewayObservationFactory`:

```java
private final GatewayObservationFactory observationFactory;

public GatewayTelemetry(
        MeterRegistry meterRegistry,
        RequestLogService requestLogService,
        GatewayCostService costService,
        GatewayObservationFactory observationFactory) {
    this.meterRegistry = meterRegistry;
    this.requestLogService = requestLogService;
    this.costService = costService;
    this.observationFactory = observationFactory;
}
```

Keep a backward-compatible constructor for tests and Spring wiring during the transition:

```java
public GatewayTelemetry(
        MeterRegistry meterRegistry,
        RequestLogService requestLogService,
        GatewayCostService costService) {
    this(meterRegistry, requestLogService, costService, new GatewayObservationFactory());
}
```

In `recordNonStream`, build:

```java
GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, status);
String provider = providerTag(snapshot);
Optional<CostObservation> costObservation = status < 400
        ? costService.observe(snapshot, responseBody)
        : Optional.empty();
```

Record semantic decision only when `snapshot.semanticCacheStatus() != SemanticCacheStatus.NONE`:

```java
private void recordSemanticDecision(GatewayContext context, GatewayObservationSnapshot snapshot) {
    if (snapshot.semanticCacheStatus() == SemanticCacheStatus.NONE) {
        return;
    }
    meterRegistry.counter(
            "gateway.semantic.cache.decisions",
            "model", context.request().getModel(),
            "decision", snapshot.semanticCacheStatus().name().toLowerCase(java.util.Locale.ROOT),
            "reason", snapshot.semanticBypassReason() == null ? "none" : snapshot.semanticBypassReason()
    ).increment();
}
```

Record errors:

```java
private void recordSemanticErrors(GatewayContext context) {
    if (context.semanticLookupResult().filter("ERROR"::equals).isPresent()) {
        meterRegistry.counter(
                "gateway.semantic.cache.errors",
                "model", context.request().getModel(),
                "operation", "lookup").increment();
    }
    if (context.semanticStoreResult().filter("FAILED"::equals).isPresent()) {
        meterRegistry.counter(
                "gateway.semantic.cache.errors",
                "model", context.request().getModel(),
                "operation", "store").increment();
    }
}
```

Update provider tag:

```java
private String providerTag(GatewayObservationSnapshot snapshot) {
    return switch (snapshot.servedBy()) {
        case CACHE, COALESCED -> "cache";
        case PROVIDER -> snapshot.actualUpstreamProvider() == null ? "unknown" : snapshot.actualUpstreamProvider();
        case ERROR -> snapshot.actualUpstreamProvider() == null ? "none" : snapshot.actualUpstreamProvider();
        case NONE -> "none";
    };
}
```

Update cost metric tags to include `pricing_provider` and `basis`:

```java
"provider", providerTag(snapshot),
"pricing_provider", cost.pricingProvider(),
"basis", cost.costBasis().name()
```

Update request log publishing to include snapshot and `CostObservation`.

- [ ] **Step 6: Run telemetry tests to verify GREEN**

Run:

```bash
mvn -Dtest=GatewayTelemetryTest test
```

Expected: telemetry tests pass.

---

### Task 5: Response Header Contract

**Files:**
- Modify: `src/main/java/com/llmgateway/pipeline/GatewayResponseHeaderFactory.java`
- Modify: `src/test/java/com/llmgateway/pipeline/GatewayResponseHeaderFactoryTest.java`

- [ ] **Step 1: Write failing header tests**

Add to `GatewayResponseHeaderFactoryTest`:

```java
@Test
void semanticHitHeadersDoNotExposeProvider() {
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_HIT");
    context.semanticCacheStatus("HIT");
    context.upstreamProvider("deepseek");
    context.providerBackedResponse(false);

    HttpHeaders headers = new GatewayResponseHeaderFactory().create(context, true);

    assertThat(headers.getFirst("x-gateway-cache")).isEqualTo("SEMANTIC_HIT");
    assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("cache");
    assertThat(headers.getFirst("x-gateway-semantic-cache")).isEqualTo("HIT");
    assertThat(headers.getFirst("x-gateway-provider")).isNull();
}

@Test
void semanticMissProviderHeadersExposeActualProviderOnlyWhenProviderBacked() {
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_MISS");
    context.semanticCacheStatus("MISS");
    context.providerBackedResponse(true);
    context.actualUpstreamProvider("deepseek");

    HttpHeaders headers = new GatewayResponseHeaderFactory().create(context, true);

    assertThat(headers.getFirst("x-gateway-cache")).isEqualTo("SEMANTIC_MISS");
    assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("provider");
    assertThat(headers.getFirst("x-gateway-semantic-cache")).isEqualTo("MISS");
    assertThat(headers.getFirst("x-gateway-provider")).isEqualTo("deepseek");
}

@Test
void semanticBypassHeadersExposeSafeReason() {
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_BYPASS");
    context.semanticCacheStatus("BYPASS");
    context.semanticBypassReason("HIGH_TEMPERATURE");
    context.providerBackedResponse(true);
    context.actualUpstreamProvider("deepseek");

    HttpHeaders headers = new GatewayResponseHeaderFactory().create(context, true);

    assertThat(headers.getFirst("x-gateway-semantic-cache")).isEqualTo("BYPASS");
    assertThat(headers.getFirst("x-gateway-semantic-bypass-reason")).isEqualTo("HIGH_TEMPERATURE");
}

@Test
void internalSemanticReasonIsSanitizedInHeaders() {
    GatewayContext context = context();
    context.cacheStatus("SEMANTIC_BYPASS");
    context.semanticCacheStatus("BYPASS");
    context.semanticBypassReason("PINECONE_TIMEOUT_http://internal");

    HttpHeaders headers = new GatewayResponseHeaderFactory().create(context, true);

    assertThat(headers.getFirst("x-gateway-semantic-bypass-reason")).isEqualTo("INTERNAL_ERROR");
}
```

- [ ] **Step 2: Run header tests to verify RED**

Run:

```bash
mvn -Dtest=GatewayResponseHeaderFactoryTest test
```

Expected: new header assertions fail because headers are not emitted and provider header is still based on `upstreamProvider`.

- [ ] **Step 3: Implement header contract**

In `GatewayResponseHeaderFactory`, add `GatewayObservationFactory` field with default constructor:

```java
private final com.llmgateway.observability.GatewayObservationFactory observationFactory;

public GatewayResponseHeaderFactory() {
    this(new com.llmgateway.observability.GatewayObservationFactory());
}

public GatewayResponseHeaderFactory(com.llmgateway.observability.GatewayObservationFactory observationFactory) {
    this.observationFactory = observationFactory;
}
```

In `apply`:

```java
GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
headers.set("x-gateway-request-id", context.requestId());
headers.set("x-gateway-cache", context.cacheStatus());
headers.set("x-gateway-served-by", snapshot.servedBy().name().toLowerCase(Locale.ROOT));
context.semanticCacheStatus().ifPresent(value -> headers.set("x-gateway-semantic-cache", value));
context.semanticBypassReason()
        .map(this::publicSemanticReason)
        .ifPresent(reason -> headers.set("x-gateway-semantic-bypass-reason", reason));
if (includeProvider && context.providerBackedResponse()) {
    context.actualUpstreamProvider()
            .or(context::upstreamProvider)
            .ifPresent(provider -> headers.set("x-gateway-provider", provider));
}
context.apiKey().ifPresent(apiKey -> headers.set("x-gateway-key-id", apiKey.id()));
```

Add sanitizer:

```java
private String publicSemanticReason(String reason) {
    return switch (reason) {
        case "DISABLED", "CACHE_OFF", "STREAM", "MISSING_TEMPERATURE", "HIGH_TEMPERATURE",
                "HIGH_TOP_P", "MULTIPLE_N", "TOOLS_PRESENT", "TOOL_CHOICE_PRESENT",
                "UNSUPPORTED_REQUEST_SHAPE", "UNSUPPORTED_EXTRA_FIELD",
                "UNSUPPORTED_MESSAGE_CONTENT", "LOOKUP_ERROR" -> reason;
        default -> "INTERNAL_ERROR";
    };
}
```

- [ ] **Step 4: Run header tests to verify GREEN**

Run:

```bash
mvn -Dtest=GatewayResponseHeaderFactoryTest test
```

Expected: header tests pass.

---

### Task 6: Cross-Component Observability Contract

**Files:**
- Create: `src/test/java/com/llmgateway/observability/GatewayObservabilityContractTest.java`
- Modify existing implementation only if this contract exposes inconsistency.

- [ ] **Step 1: Write contract tests**

Create tests that instantiate `GatewayResponseHeaderFactory`, `GatewayTelemetry`, `GatewayCostService`, and `GatewayObservationFactory` together:

```java
package com.llmgateway.observability;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.config.GatewayProperties;
import com.llmgateway.cost.GatewayCostService;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayResponse;
import com.llmgateway.pipeline.GatewayResponseHeaderFactory;
import com.llmgateway.router.RoutingDecision;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class GatewayObservabilityContractTest {

    private final GatewayProperties properties = new GatewayProperties();
    private final GatewayObservationFactory observationFactory = new GatewayObservationFactory();
    private final GatewayCostService costService = new GatewayCostService(properties, new ObjectMapper());
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    private final CapturingRequestLogService logs = new CapturingRequestLogService();
    private final GatewayTelemetry telemetry = new GatewayTelemetry(
            meterRegistry,
            logs,
            costService,
            observationFactory);
    private final GatewayResponseHeaderFactory headerFactory = new GatewayResponseHeaderFactory(observationFactory);

    @Test
    void semanticHitIsConsistentAcrossSnapshotCostMetricsLogAndHeaders() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider);
        context.cacheStatus("SEMANTIC_HIT");
        context.semanticCacheStatus("HIT");
        context.semanticLookupResult("HIT");
        context.semanticStoreResult("SKIPPED");

        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);
        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(snapshot.cacheServed()).isTrue();
        assertThat(snapshot.providerBackedResponse()).isFalse();
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.CACHE);
        assertThat(headers.getFirst("x-gateway-provider")).isNull();
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("cache");
        assertThat(meterRegistry.find("gateway.cost.saved.usd")
                .tags("cache", "SEMANTIC_HIT", "provider", "cache", "pricing_provider", "deepseek")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("cache", "SEMANTIC_HIT", "provider", "cache")
                .counter()).isNull();
        assertThat(logs.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("HIT");
                    assertThat(log.servedBy()).isEqualTo("CACHE");
                    assertThat(log.providerBackedResponse()).isFalse();
                    assertThat(log.savedCostEstimated()).isTrue();
                });
    }

    @Test
    void semanticMissProviderSuccessIsConsistentAcrossAllSurfaces() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider);
        context.cacheStatus("SEMANTIC_MISS");
        context.semanticCacheStatus("MISS");
        context.semanticLookupResult("MISS");
        context.semanticStoreResult("SUCCESS");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        GatewayObservationSnapshot snapshot = observationFactory.snapshot(context, 200);
        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);
        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(snapshot.cacheServed()).isFalse();
        assertThat(snapshot.servedBy()).isEqualTo(ServedBy.PROVIDER);
        assertThat(headers.getFirst("x-gateway-provider")).isEqualTo("deepseek");
        assertThat(headers.getFirst("x-gateway-served-by")).isEqualTo("provider");
        assertThat(meterRegistry.find("gateway.cost.usd")
                .tags("cache", "SEMANTIC_MISS", "provider", "deepseek", "pricing_provider", "deepseek")
                .counter()
                .count()).isCloseTo(0.002, within(1.0e-12));
        assertThat(logs.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("MISS");
                    assertThat(log.servedBy()).isEqualTo("PROVIDER");
                    assertThat(log.providerCallAttempted()).isTrue();
                    assertThat(log.providerBackedResponse()).isTrue();
                    assertThat(log.costUsd()).isCloseTo(0.002, within(1.0e-12));
                });
    }

    @Test
    void semanticBypassProviderSuccessPreservesBypassReasonEverywhere() {
        GatewayProperties.Provider provider = pricedProvider("deepseek", 0.01, 0.02);
        properties.getProviders().clear();
        properties.getProviders().add(provider);
        GatewayContext context = context(provider);
        context.cacheStatus("SEMANTIC_BYPASS");
        context.semanticCacheStatus("BYPASS");
        context.semanticBypassReason("HIGH_TEMPERATURE");
        context.semanticLookupResult("BYPASS");
        context.semanticStoreResult("SKIPPED");
        context.providerCallAttempted(true);
        context.providerBackedResponse(true);
        context.actualUpstreamProvider("deepseek");

        telemetry.recordNonStream(context, GatewayResponse.ok(responseBody(100, 50)), null);
        HttpHeaders headers = headerFactory.create(context, true);

        assertThat(headers.getFirst("x-gateway-semantic-bypass-reason")).isEqualTo("HIGH_TEMPERATURE");
        assertThat(meterRegistry.find("gateway.semantic.cache.decisions")
                .tags("decision", "bypass", "reason", "HIGH_TEMPERATURE", "model", "deepseek-chat")
                .counter()
                .count()).isEqualTo(1);
        assertThat(logs.logs).singleElement()
                .satisfies(log -> {
                    assertThat(log.semanticCacheStatus()).isEqualTo("BYPASS");
                    assertThat(log.semanticBypassReason()).isEqualTo("HIGH_TEMPERATURE");
                    assertThat(log.semanticLookupResult()).isEqualTo("BYPASS");
                    assertThat(log.semanticStoreResult()).isEqualTo("SKIPPED");
                });
    }

    private GatewayContext context(GatewayProperties.Provider provider) {
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        GatewayContext context = GatewayContext.create(request, HttpHeaders.EMPTY);
        context.routingDecision(new RoutingDecision(provider, List.of(), "model-alias"));
        return context;
    }

    private GatewayProperties.Provider pricedProvider(String providerName, double inputPer1k, double outputPer1k) {
        GatewayProperties.Provider provider = new GatewayProperties.Provider();
        provider.setName(providerName);
        provider.setBaseUrl("https://api.example.com");
        provider.setModels(List.of("deepseek-chat"));
        GatewayProperties.Pricing pricing = new GatewayProperties.Pricing();
        pricing.setInputPer1k(inputPer1k);
        pricing.setOutputPer1k(outputPer1k);
        provider.setPricing(Map.of("deepseek-chat", pricing));
        return provider;
    }

    private Map<String, Object> responseBody(int inputTokens, int outputTokens) {
        return Map.of("usage", Map.of(
                "prompt_tokens", inputTokens,
                "completion_tokens", outputTokens,
                "total_tokens", inputTokens + outputTokens));
    }

    private static final class CapturingRequestLogService implements RequestLogService {
        private final List<RequestLog> logs = new ArrayList<>();

        @Override
        public void publish(RequestLog requestLog) {
            logs.add(requestLog);
        }
    }
}
```

- [ ] **Step 2: Run contract tests to verify RED**

Run:

```bash
mvn -Dtest=GatewayObservabilityContractTest test
```

Expected: failures expose missing telemetry/header/log/cost integration before Tasks 3-5 are implemented, or pass after those tasks are complete.

- [ ] **Step 3: Fix any contract inconsistencies**

Only make changes that reconcile the tested contract. Do not add new metrics or fields beyond the plan.

- [ ] **Step 4: Run contract tests to verify GREEN**

Run:

```bash
mvn -Dtest=GatewayObservabilityContractTest test
```

Expected: contract tests pass.

---

### Task 7: Focused And Full Verification

**Files:**
- All S3 files.

- [ ] **Step 1: Run focused S3 tests**

Run:

```bash
mvn -Dtest=GatewayObservationSnapshotTest,GatewayCostServiceTest,GatewayTelemetryTest,GatewayResponseHeaderFactoryTest,GatewayObservabilityContractTest,DefaultResilientCallerTest,SemanticCacheStageTest test
```

Expected: all focused S3 and touched existing tests pass.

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

Expected: no whitespace errors; status shows only S3 plan, S3 source, and S3 tests.

- [ ] **Step 4: Commit S3 plan**

Run:

```bash
git add docs/superpowers/plans/2026-07-06-semantic-cache-s3.md
git commit -m "docs: 规划语义缓存观测与成本语义契约"
```

Expected: one docs commit on `codex/semantic-cache-s3`.

- [ ] **Step 5: Commit S3 implementation**

Run:

```bash
git add src/main/java/com/llmgateway src/test/java/com/llmgateway
git commit -m "feat: 补齐语义缓存观测与成本语义契约"
```

Expected: one implementation commit on `codex/semantic-cache-s3`.

---

## Self-Review

- Spec coverage: snapshot contract, provider lifecycle, semantic lookup/store result, cost semantics, semantic metrics, request logs, response headers, and cross-component contract tests are covered.
- Scope check: S3 deliberately excludes stream semantic cache, Grafana dashboards, real vector adapters, real embedding adapters, benchmark work, and complex token estimation source tracking.
- Type consistency: snapshot enums, `CostObservation`, `GatewayContext` fields, request log fields, header names, and metric names are consistent across tasks.
- Metrics cardinality: metric tags are limited to model, decision, reason, operation, provider, pricing provider, cache, and basis; no tenant, request id, prompt hash, exception message, or vector collection name is used.
