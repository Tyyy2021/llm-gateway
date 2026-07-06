# LLM Gateway Cache Cost Benchmark Report

## Environment

| Item | Value |
| --- | --- |
| Date | 2026-07-02T14:55:09Z |
| Base commit | `3f691b5` plus local uncommitted M2/M3 changes |
| Machine | WSL2, Linux x86_64 |
| Java | OpenJDK 21.0.11 |
| Spring profile | `cache-cost-demo` |
| Redis | Local Redis on `localhost:6379` |
| Provider | `mock-metered`, `mock-delay: 20ms` |

## Command

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=cache-cost-demo
scripts/benchmark-cache-cost.sh \
  --requests 200 \
  --concurrency 20 \
  --prompt "cache cost benchmark formal 20260702T2254"
```

Generated files:

- `benchmark-results/20260702T145509Z-cache-cost.md`
- `benchmark-results/20260702T145509Z-cache-cost.tsv`
- `benchmark-results/20260702T145509Z-metrics.txt`

## Results

| Scenario | Requests | 2xx | Errors | QPS | Avg ms | P50 ms | P95 ms | P99 ms | Cache status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Exact cache hit | 200 | 200 | 0 | 420.17 | 20.94 | 18.371 | 48.253 | 62.316 | 200 `HIT` |
| Cache bypass baseline | 200 | 200 | 0 | 77.46 | 25.73 | 23.386 | 34.912 | 66.323 | 200 `BYPASS` |

Warmup produced one `MISS` to populate exact cache for the benchmark prompt.

## Cost Metrics Snapshot

```text
gateway_cost_saved_usd_total{cache="HIT",model="deepseek-chat",provider="mock-metered"} 6.0E-4
gateway_cost_usd_total{cache="BYPASS",model="deepseek-chat",provider="mock-metered"} 6.0E-4
gateway_cost_usd_total{cache="MISS",model="deepseek-chat",provider="mock-metered"} 3.0E-6
gateway_tokens_total{cache="BYPASS",direction="input",model="deepseek-chat",provider="mock-metered"} 200.0
gateway_tokens_total{cache="BYPASS",direction="output",model="deepseek-chat",provider="mock-metered"} 200.0
gateway_tokens_total{cache="HIT",direction="input",model="deepseek-chat",provider="mock-metered"} 200.0
gateway_tokens_total{cache="HIT",direction="output",model="deepseek-chat",provider="mock-metered"} 200.0
```

## Interpretation

This run demonstrates the gateway's cost-governance path under a controlled local mock workload:

- exact cache short-circuited 200 repeated requests without calling the provider;
- bypassed requests still reached the provider and recorded actual cost;
- cache hits recorded saved cost equal to the avoided provider cost for the same usage shape;
- the same data is exposed through Prometheus metrics for Grafana dashboard panels.

Do not present these numbers as real external-model throughput. They are local gateway-infrastructure numbers using a mock provider with a fixed 20 ms delay. Real-provider benchmarking should be recorded separately with provider name, model, network location, and upstream `usage` behavior.
