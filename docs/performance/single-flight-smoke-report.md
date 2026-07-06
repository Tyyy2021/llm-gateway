# Exact Cache Single-Flight Smoke Report

## Environment

| Item | Value |
| --- | --- |
| Date | 2026-07-02T15:06:13Z |
| Profile | `cache-cost-demo` |
| Provider | `mock-metered`, `mock-delay: 20ms` |
| Prompt | `single flight smoke 20260702T2305` |
| Requests per phase | 40 |
| Concurrency | 20 |
| Warmup | disabled |

## Command

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=cache-cost-demo
scripts/benchmark-cache-cost.sh \
  --requests 40 \
  --concurrency 20 \
  --no-warmup \
  --prompt "single flight smoke 20260702T2305" \
  --report-dir /tmp/llm-gateway-single-flight-smoke
```

## Result

| Phase | Total | 2xx | Errors | HIT | COALESCED | MISS/BYPASS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| cache-hit cold start | 40 | 40 | 0 | 20 | 19 | 1/0 |
| cache-bypass baseline | 40 | 40 | 0 | 0 | 0 | 0/40 |

Prometheus snapshot:

```text
gateway_cache_miss_total{model="deepseek-chat"} 1.0
gateway_cache_coalesced_total{model="deepseek-chat"} 19.0
gateway_cache_hit_total{model="deepseek-chat"} 20.0
gateway_provider_calls_total{fallback="false",model="deepseek-chat",outcome="success",provider="mock-metered"} 41.0
gateway_cost_saved_usd_total{cache="COALESCED",model="deepseek-chat",provider="mock-metered"} 5.699999999999998E-5
gateway_cost_saved_usd_total{cache="HIT",model="deepseek-chat",provider="mock-metered"} 5.999999999999998E-5
gateway_cost_usd_total{cache="MISS",model="deepseek-chat",provider="mock-metered"} 3.0E-6
gateway_cost_usd_total{cache="BYPASS",model="deepseek-chat",provider="mock-metered"} 1.2000000000000008E-4
```

Interpretation:

- The first cold cache wave produced one upstream `MISS`.
- Nineteen concurrent same-key requests joined the in-flight upstream call as `COALESCED`, so they did not create duplicate provider calls.
- The second half of the cache phase became normal Redis exact-cache `HIT`.
- The bypass phase intentionally made 40 provider calls.

This is a smoke run, not a formal performance benchmark. It validates the stampede-protection behavior and the cost-accounting distinction between `MISS`, `COALESCED`, `HIT`, and `BYPASS`.
