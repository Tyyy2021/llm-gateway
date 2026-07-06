# LLM Gateway Performance Report

Use this file as the stable format for resume-ready benchmark evidence. Keep generated raw outputs under `benchmark-results/`, which is ignored by git.

## Environment

| Item | Value |
| --- | --- |
| Date |  |
| Commit |  |
| Machine |  |
| Java |  |
| Spring profile | `cache-cost-demo` |
| Redis | Docker Compose `redis:7.4-alpine` |
| Prometheus/Grafana | Docker Compose |

## Commands

```bash
docker compose up -d redis prometheus grafana
mvn spring-boot:run -Dspring-boot.run.profiles=cache-cost-demo
scripts/benchmark-cache-cost.sh --requests 200 --concurrency 20
```

## Metrics To Record

| Scenario | QPS | Avg ms | P95 ms | P99 ms | 2xx | Errors | Cache hit rate | Actual cost USD | Saved cost USD |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Exact cache hit |  |  |  |  |  |  |  |  |  |
| Cache bypass baseline |  |  |  |  |  |  |  |  |  |

## Prometheus Evidence

```promql
sum(increase(gateway_cache_hit_total[5m]))
sum(increase(gateway_cache_miss_total[5m]))
sum(increase(gateway_cache_coalesced_total[5m]))
sum(increase(gateway_cost_usd_total[5m]))
sum(increase(gateway_cost_saved_usd_total[5m]))
sum by (direction, cache) (increase(gateway_tokens_total[5m]))
histogram_quantile(0.95, sum by (le, cache) (rate(gateway_latency_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le, cache) (rate(gateway_latency_seconds_bucket[5m])))
```

## Result Summary

Write the final numbers in one paragraph:

> Under the `cache-cost-demo` profile, the gateway handled ___ requests at ___ concurrency. Exact-cache hits reached ___ QPS with p95 ___ ms and p99 ___ ms. Cache bypass baseline reached ___ QPS with p95 ___ ms and p99 ___ ms. The run recorded $___ actual upstream cost and $___ saved cost, demonstrating the cost-governance path from routing to metrics to dashboard.

## Notes

- Do not use numbers from a run with non-zero unexplained errors.
- For real-provider runs, record provider name, model pricing config, and whether the upstream emitted OpenAI-compatible `usage`.
- For fallback recovery runs, add `gateway_provider_fallbacks_total`, `gateway_provider_retries_total`, and `gateway_circuitbreaker_state` screenshots from Grafana.
