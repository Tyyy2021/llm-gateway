# LLM Gateway Semantic Cache Benchmark Report

## Environment

| Item | Value |
| --- | --- |
| Date | 2026-07-11T02:03:13Z |
| Base commit | `370fde5` plus local M3-S4 changes |
| Machine | WSL2, Linux x86_64 |
| Java | OpenJDK 21.0.11 |
| Spring profile | `semantic-cache-demo` |
| Redis | Existing local Redis on `localhost:6379` |
| Provider | `mock-semantic`, fixed `50ms` delay |
| Embedding | `local-lexical-v1` |
| Vector store | In-memory, tenant scoped |

## Command

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=semantic-cache-demo
scripts/benchmark-semantic-cache.sh \
  --requests 200 \
  --concurrency 20 \
  --run-token formal20260711b
```

Generated files:

- `benchmark-results/20260711T020313Z-semantic-cache.md`
- `benchmark-results/20260711T020313Z-semantic-cache.tsv`
- `benchmark-results/20260711T020313Z-metrics-before.txt`
- `benchmark-results/20260711T020313Z-metrics-after.txt`
- `benchmark-results/20260711T020313Z-curl-errors.log`

## Contract Results

| Scenario | Requests | Expected | Observed | Result |
| --- | ---: | --- | --- | --- |
| Seed request | 1 | Semantic miss, provider served | `SEMANTIC_MISS`, provider `mock-semantic` | PASS |
| Equivalent prompt | 200 | Semantic hit, cache served | 200 `SEMANTIC_HIT`, no provider header | PASS |
| Explicit cache off | 200 | Provider baseline | 200 `BYPASS`, provider `mock-semantic` | PASS |
| Unrelated prompt | 1 | No semantic reuse | `SEMANTIC_MISS` | PASS |
| High temperature | 1 | Eligibility bypass | `SEMANTIC_BYPASS` | PASS |
| Other tenant | 1 | Tenant isolation | `SEMANTIC_MISS` | PASS |

All 404 requests returned 2xx responses, and the curl error log was empty.

## Performance Results

| Scenario | Requests | 2xx | Errors | QPS | Avg ms | P50 ms | P95 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Semantic cache hit | 200 | 200 | 0 | 378.07 | 20.74 | 13.508 | 50.090 | 72.055 |
| Cache bypass baseline | 200 | 200 | 0 | 40.48 | 55.60 | 54.193 | 62.873 | 66.949 |

Under this controlled local workload:

- semantic-hit throughput was `9.34x` the cache-bypass baseline;
- average gateway latency decreased by `62.70%`;
- P95 latency decreased by `20.33%`.

## Cost And Observability Evidence

The benchmark calculates metric deltas from snapshots taken immediately before and after the run:

| Metric | Delta / Value |
| --- | ---: |
| Semantic hit decisions | 200 |
| Semantic miss decisions | 3 |
| Semantic bypass decisions | 1 |
| Hit similarity observations | 200 |
| Estimated saved cost | `$0.000600` |
| Bypass actual cost | `$0.000600` |
| Live semantic entries after run | 3 |

The saved-cost series uses `provider="cache"`, `pricing_provider="mock-semantic"`, `cache="SEMANTIC_HIT"`, and `basis="SEMANTIC_COUNTERFACTUAL"`. The bypass cost series uses the actual provider and `basis="PROVIDER_USAGE"`.

## Interpretation

This run demonstrates the complete guarded semantic-cache path:

- the seed request missed exact and semantic caches, reached the provider, and populated both caches;
- a punctuation-only request variant produced a different exact-cache key but the same lexical embedding and was served from semantic cache;
- semantic hits were not materialized into exact cache, so all 200 equivalent requests remained observable as `SEMANTIC_HIT`;
- explicit cache bypass reached the provider and recorded actual cost;
- semantic hits recorded estimated saved cost from the routed provider's pricing;
- unrelated, high-temperature, and cross-tenant requests did not reuse the seeded response;
- Prometheus exposed decision counters, similarity summaries, lookup histograms, fail-open counters, and the local entry gauge.

## Limitations

These are local gateway-infrastructure numbers, not external-model performance results. The run uses a deterministic lexical embedding, an in-memory vector store, a fixed mock response, and a fixed provider delay. A production evaluation must separately measure real embedding latency, vector-database behavior, model quality, network variance, and false-positive semantic matches.
