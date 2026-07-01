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
