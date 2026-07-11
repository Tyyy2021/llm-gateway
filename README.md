# LLM Gateway

OpenAI-compatible LLM gateway built with Java 21 and Spring Boot WebFlux.

## Current Milestone

M0 is implemented:

- `POST /v1/chat/completions` non-streaming proxy
- `GET /v1/models`
- OpenAI-compatible request DTOs with unknown-field passthrough
- OpenAI-style error response
- DeepSeek as the first OpenAI-compatible upstream provider
- Actuator health and Prometheus endpoint exposure

M1 foundation is implemented:

- Explicit gateway pipeline with ordered stages
- Virtual key authentication using SHA-256 key hashes
- Redis Lua token-bucket rate limiting with Redis server time
- Conservative exact cache for low-temperature, non-tool requests
- Model-based provider registry and router
- Smooth weighted provider routing for canary and load-balancing demos
- Micrometer metrics for requests, latency, cache and rate-limit rejection
- Async request logs kept off the WebFlux event loop
- SSE streaming relay for `stream=true`
- Stream fallback only before the first upstream chunk is emitted

M3 semantic-cache stages S1 through S4 are implemented:

- Deterministic prompt rendering, local lexical embeddings, and an in-memory vector store
- Tenant- and model-scoped lookup with TTL, similarity threshold, and conservative eligibility gates
- Exact-miss semantic lookup, provider write-through, and fail-open behavior
- Actual-versus-saved cost semantics for provider calls and semantic hits
- Semantic decisions, lookup histograms, similarity summaries, entry gauge, logs, and response headers
- A no-external-key demo profile, contract benchmark, checked-in report, and Grafana panels

M3-S5 production embedding and vector-store adapters remain follow-up work.

## Run

```bash
docker compose up -d redis
export DEEPSEEK_API_KEY=your_deepseek_key
mvn spring-boot:run
```

If Docker Compose is unavailable but Redis is installed locally:

```bash
redis-server --port 6379 --save '' --appendonly no --dir /tmp
```

If `docker compose up -d redis` reports that port `6379` is already in use, check whether a system Redis service is running:

```bash
systemctl status redis-server --no-pager
sudo systemctl stop redis-server
docker compose up -d redis
```

The service starts at `http://localhost:8080`.

## Observability Stack

The compose file can also start Prometheus and Grafana. Prometheus scrapes the gateway running on the host at `http://localhost:8080/actuator/prometheus`.

```bash
docker compose up -d redis prometheus grafana
```

Grafana is available at `http://localhost:3000` with `admin` / `admin`. The provisioned `LLM Gateway Overview` dashboard shows throughput, latency, exact and semantic cache decisions, semantic lookup latency and similarity, token accounting, actual cost, saved cost, fallback/retry counts, routing decisions, stream latency, and circuit-breaker state.

## Design Docs

- Semantic cache design: `docs/design/semantic-cache-design.md`
- Semantic cache S4 design: `docs/superpowers/specs/2026-07-11-semantic-cache-s4-design.md`

## Verify

```bash
curl -s http://localhost:8080/actuator/health
curl -s http://localhost:8080/v1/models
curl -s -X POST http://localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer gw_test_key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","temperature":0.2,"messages":[{"role":"user","content":"用一句话介绍你自己。"}]}'

curl -N -X POST http://localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer gw_test_key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","stream":true,"stream_options":{"include_usage":true},"temperature":0.2,"messages":[{"role":"user","content":"用三句话介绍 SSE 流式输出。"}]}'
```

The local development virtual key is `gw_test_key`; only its SHA-256 hash is stored in configuration.
Repeat the same low-temperature request to see `x-gateway-cache: HIT` in the response headers.

Prometheus metrics are exposed at:

```bash
curl -s http://localhost:8080/actuator/prometheus | grep gateway_
```

Streaming metrics are exposed as `gateway_stream_requests_total` and `gateway_stream_latency_seconds`.
Routing metrics are exposed as `gateway_routing_decisions_total`.
Cost metrics for OpenAI-compatible `usage` are exposed as `gateway_cost_usd_total`, `gateway_cost_saved_usd_total`, and `gateway_tokens_total`; streaming requests are accounted when an upstream usage chunk is present.

## Cache Cost Demo

The `cache-cost-demo` profile uses a priced mock provider and exact cache, so it can demonstrate cost accounting without a real model API key. The first request is a cache miss and records actual cost; the second identical request is a cache hit and records saved cost.

```bash
docker compose up -d redis prometheus grafana
mvn spring-boot:run -Dspring-boot.run.profiles=cache-cost-demo

for i in 1 2; do
  curl -s -i -X POST http://localhost:8080/v1/chat/completions \
    -H 'Authorization: Bearer gw_test_key' \
    -H 'Content-Type: application/json' \
    -d '{"model":"deepseek-chat","temperature":0.2,"top_p":0.2,"messages":[{"role":"user","content":"cache cost demo"}]}' \
    | grep -i 'x-gateway-cache'
done

curl -s http://localhost:8080/actuator/prometheus | grep -E 'gateway_cost_(usd|saved_usd)_total|gateway_tokens_total|gateway_cache_(hit|miss|coalesced)_total'
```

## Benchmark

For repeatable local benchmark evidence, run the cache/cost benchmark script against the `cache-cost-demo` profile. It writes raw request data, a metrics snapshot, and a Markdown report under `benchmark-results/`.

```bash
docker compose up -d redis prometheus grafana
mvn spring-boot:run -Dspring-boot.run.profiles=cache-cost-demo

scripts/benchmark-cache-cost.sh --requests 200 --concurrency 20
```

Use `docs/performance/benchmark-report-template.md` to copy stable numbers into a resume-ready report.
The latest checked-in local cache/cost report is `docs/performance/latest-cache-cost-report.md`.
The single-flight stampede-protection smoke report is `docs/performance/single-flight-smoke-report.md`.

## Semantic Cache Demo

The `semantic-cache-demo` profile uses a priced mock provider, local lexical embeddings, and an in-memory vector store. It keeps exact cache enabled to prove that two distinct exact keys can still produce a semantic hit. No external model or embedding API key is required.

```bash
docker compose up -d redis prometheus grafana
mvn spring-boot:run -Dspring-boot.run.profiles=semantic-cache-demo
```

In another terminal, send two prompts with identical lexical tokens but different punctuation. A unique repeated token prevents entries from earlier runs from matching the seed request.

```bash
RUN_TOKEN="demo$(date +%s)"
PROMPT_A="semantic cache evidence $RUN_TOKEN $RUN_TOKEN $RUN_TOKEN $RUN_TOKEN."
PROMPT_B="semantic cache evidence $RUN_TOKEN $RUN_TOKEN $RUN_TOKEN $RUN_TOKEN!"

for PROMPT in "$PROMPT_A" "$PROMPT_B"; do
  curl -s -D - -o /dev/null -X POST http://localhost:8080/v1/chat/completions \
    -H 'Authorization: Bearer gw_test_key' \
    -H 'Content-Type: application/json' \
    -d "{\"model\":\"deepseek-chat\",\"temperature\":0.2,\"top_p\":0.2,\"messages\":[{\"role\":\"user\",\"content\":\"$PROMPT\"}]}" \
    | grep -Ei 'x-gateway-(cache|semantic-cache|served-by|provider)'
done
```

The first request should report `SEMANTIC_MISS` and `served-by: provider`. The second should report `SEMANTIC_HIT` and `served-by: cache`, without an `x-gateway-provider` header. Explicit cache bypass returns to the provider:

```bash
curl -s -D - -o /dev/null -X POST http://localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer gw_test_key' \
  -H 'Content-Type: application/json' \
  -H 'x-gateway-cache: off' \
  -d "{\"model\":\"deepseek-chat\",\"temperature\":0.2,\"top_p\":0.2,\"messages\":[{\"role\":\"user\",\"content\":\"$PROMPT_B\"}]}" \
  | grep -Ei 'x-gateway-(cache|semantic-cache|served-by|provider)'
```

The profile also defines `gw_other_test_key` in a separate tenant for isolation checks. Local lexical embeddings are deterministic demo infrastructure, not a production semantic model.

## Semantic Cache Benchmark

The dedicated benchmark validates response-header contracts, tenant and eligibility controls, latency, throughput, actual cost, saved cost, similarity observations, and the local entry gauge.

```bash
scripts/benchmark-semantic-cache.sh --requests 200 --concurrency 20
```

Raw requests, before/after metrics, curl errors, and a generated Markdown report are written under `benchmark-results/`. The latest checked-in run is `docs/performance/latest-semantic-cache-report.md`.

## Fallback Demo

The `fallback-demo` profile puts a failing mock provider before DeepSeek. A request to `deepseek-chat` first hits `broken`, receives a mock 500, and then falls back to `deepseek`.

```bash
export DEEPSEEK_API_KEY=your_deepseek_key
mvn spring-boot:run -Dspring-boot.run.profiles=fallback-demo

curl -s -X POST http://localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer gw_test_key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","temperature":0.2,"messages":[{"role":"user","content":"只回答 fallback-ok"}]}'

curl -s http://localhost:8080/actuator/prometheus | grep 'gateway_provider_fallbacks_total'
```

## Real OpenAI-Compatible Backup Demo

The `multi-provider-demo` profile configures DeepSeek plus a second OpenAI-compatible backup endpoint for the same public model alias. Use this with a real compatible endpoint that accepts `deepseek-chat`.

```bash
export DEEPSEEK_API_KEY=your_deepseek_key
export BACKUP_OPENAI_COMPATIBLE_BASE_URL=https://your-compatible-endpoint.example.com
export BACKUP_OPENAI_COMPATIBLE_API_KEY=your_backup_key
mvn spring-boot:run -Dspring-boot.run.profiles=multi-provider-demo
```

## Weighted Routing Demo

The `weighted-demo` profile uses two mock providers and the `weighted` routing strategy. It does not require a real model API key. Consecutive requests to the same model are distributed with smooth weighted round-robin; the demo profile uses a `2:1` ratio.

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=weighted-demo

for i in 1 2 3; do
  curl -s -i -X POST http://localhost:8080/v1/chat/completions \
    -H 'Authorization: Bearer gw_test_key' \
    -H 'Content-Type: application/json' \
    -d '{"model":"deepseek-chat","temperature":0.9,"messages":[{"role":"user","content":"route demo"}]}' \
    | grep -i 'x-gateway-provider'
done

curl -s http://localhost:8080/actuator/prometheus | grep 'gateway_routing_decisions_total'
```

## Cost-Aware Routing Demo

The `cost-aware-demo` profile uses two mock providers with different model prices. It does not require a real model API key. The router estimates request cost from prompt size and `max_tokens`, then selects the cheapest priced provider while keeping the other providers as fallbacks.

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=cost-aware-demo

curl -s -i -X POST http://localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer gw_test_key' \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","max_tokens":1000,"temperature":0.9,"messages":[{"role":"user","content":"cost route demo"}]}' \
  | grep -i 'x-gateway-provider'

curl -s http://localhost:8080/actuator/prometheus | grep 'gateway_routing_decisions_total'
```
