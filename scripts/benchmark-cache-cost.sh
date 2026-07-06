#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
API_KEY="${API_KEY:-gw_test_key}"
MODEL="${MODEL:-deepseek-chat}"
PROMPT="${PROMPT:-cache cost benchmark}"
TEMPERATURE="${TEMPERATURE:-0.2}"
TOP_P="${TOP_P:-0.2}"
REQUESTS="${REQUESTS:-100}"
CONCURRENCY="${CONCURRENCY:-10}"
REPORT_DIR="${REPORT_DIR:-benchmark-results}"
CONNECT_TIMEOUT="${CONNECT_TIMEOUT:-2}"
MAX_TIME="${MAX_TIME:-15}"
WARMUP="true"

usage() {
  cat <<'EOF'
Usage: scripts/benchmark-cache-cost.sh [options]

Runs a repeatable cache/cost benchmark against a running LLM Gateway.

Recommended setup:
  docker compose up -d redis prometheus grafana
  mvn spring-boot:run -Dspring-boot.run.profiles=cache-cost-demo

Options:
  --url URL             Gateway base URL. Default: http://localhost:8080
  --api-key KEY         Gateway virtual key. Default: gw_test_key
  --model MODEL         Model name. Default: deepseek-chat
  --prompt TEXT         Prompt text without quotes/backslashes. Default: cache cost benchmark
  --requests N          Requests per phase. Default: 100
  --concurrency N       Concurrent workers. Default: 10
  --report-dir DIR      Output directory. Default: benchmark-results
  --no-warmup           Skip the initial cache warmup request.
  -h, --help            Show this help.

Outputs:
  benchmark-results/<timestamp>-cache-cost.tsv
  benchmark-results/<timestamp>-cache-cost.md
  benchmark-results/<timestamp>-metrics.txt
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --url)
      GATEWAY_URL="$2"
      shift 2
      ;;
    --api-key)
      API_KEY="$2"
      shift 2
      ;;
    --model)
      MODEL="$2"
      shift 2
      ;;
    --prompt)
      PROMPT="$2"
      shift 2
      ;;
    --requests)
      REQUESTS="$2"
      shift 2
      ;;
    --concurrency)
      CONCURRENCY="$2"
      shift 2
      ;;
    --report-dir)
      REPORT_DIR="$2"
      shift 2
      ;;
    --no-warmup)
      WARMUP="false"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

require_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Missing required command: $1" >&2
    exit 2
  fi
}

require_positive_int() {
  local name="$1"
  local value="$2"
  if ! [[ "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "$name must be a positive integer, got: $value" >&2
    exit 2
  fi
}

for command_name in awk curl date mktemp sed sort wc; do
  require_command "$command_name"
done

require_positive_int "--requests" "$REQUESTS"
require_positive_int "--concurrency" "$CONCURRENCY"

if [[ "$PROMPT" == *\"* || "$PROMPT" == *\\* ]]; then
  echo "--prompt must not contain quotes or backslashes. Keep benchmark prompts simple and stable." >&2
  exit 2
fi

GATEWAY_URL="${GATEWAY_URL%/}"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$REPORT_DIR"

RESULTS_TSV="$REPORT_DIR/${TIMESTAMP}-cache-cost.tsv"
REPORT_MD="$REPORT_DIR/${TIMESTAMP}-cache-cost.md"
METRICS_TXT="$REPORT_DIR/${TIMESTAMP}-metrics.txt"
ERROR_LOG="$REPORT_DIR/${TIMESTAMP}-curl-errors.log"

PAYLOAD="{\"model\":\"${MODEL}\",\"temperature\":${TEMPERATURE},\"top_p\":${TOP_P},\"messages\":[{\"role\":\"user\",\"content\":\"${PROMPT}\"}]}"

now_ms() {
  date +%s%3N
}

cache_status_from_headers() {
  awk '
    BEGIN { IGNORECASE = 1; found = 0 }
    /^x-gateway-cache:/ {
      value = $0
      sub(/^[^:]+:[[:space:]]*/, "", value)
      gsub(/\r/, "", value)
      print toupper(value)
      found = 1
      exit
    }
    END {
      if (!found) {
        print "NONE"
      }
    }
  ' "$1"
}

request_once() {
  local phase="$1"
  local cache_mode="$2"
  local headers_file
  local curl_output
  local exit_code
  local status
  local time_total
  local cache_status
  local latency_ms
  local cache_header_args=()

  headers_file="$(mktemp)"
  if [[ "$cache_mode" == "off" ]]; then
    cache_header_args=(-H "x-gateway-cache: off")
  fi

  set +e
  curl_output="$(
    curl -sS \
      -o /dev/null \
      -D "$headers_file" \
      -w "%{http_code} %{time_total}" \
      --connect-timeout "$CONNECT_TIMEOUT" \
      --max-time "$MAX_TIME" \
      -X POST "$GATEWAY_URL/v1/chat/completions" \
      -H "Authorization: Bearer $API_KEY" \
      -H "Content-Type: application/json" \
      "${cache_header_args[@]}" \
      --data "$PAYLOAD" \
      2>>"$ERROR_LOG"
  )"
  exit_code=$?
  set -e

  if [[ "$exit_code" -eq 0 ]]; then
    status="${curl_output%% *}"
    time_total="${curl_output##* }"
    cache_status="$(cache_status_from_headers "$headers_file")"
  else
    status="curl_${exit_code}"
    time_total="0"
    cache_status="ERROR"
  fi
  rm -f "$headers_file"

  latency_ms="$(awk -v seconds="$time_total" 'BEGIN { printf "%.3f", seconds * 1000 }')"
  printf "%s\t%s\t%s\t%s\n" "$phase" "$status" "$cache_status" "$latency_ms"
}

run_phase() {
  local phase="$1"
  local cache_mode="$2"
  local start_ms
  local end_ms
  local running=0

  echo "Running phase: $phase ($REQUESTS requests, concurrency $CONCURRENCY)" >&2
  start_ms="$(now_ms)"
  for ((i = 1; i <= REQUESTS; i += 1)); do
    request_once "$phase" "$cache_mode" >> "$RESULTS_TSV" &
    running=$((running + 1))
    if [[ "$running" -ge "$CONCURRENCY" ]]; then
      wait -n || true
      running=$((running - 1))
    fi
  done
  wait || true
  end_ms="$(now_ms)"
  echo "$((end_ms - start_ms))"
}

count_phase() {
  local phase="$1"
  awk -F '\t' -v phase="$phase" '$1 == phase { count += 1 } END { print count + 0 }' "$RESULTS_TSV"
}

count_success() {
  local phase="$1"
  awk -F '\t' -v phase="$phase" '$1 == phase && $2 ~ /^2[0-9][0-9]$/ { count += 1 } END { print count + 0 }' "$RESULTS_TSV"
}

count_cache_status() {
  local phase="$1"
  local cache_status="$2"
  awk -F '\t' -v phase="$phase" -v cache_status="$cache_status" \
    '$1 == phase && $3 == cache_status { count += 1 } END { print count + 0 }' "$RESULTS_TSV"
}

avg_latency() {
  local latency_file="$1"
  awk '{ sum += $1 } END { if (NR == 0) { printf "0.00" } else { printf "%.2f", sum / NR } }' "$latency_file"
}

percentile_latency() {
  local latency_file="$1"
  local percentile="$2"
  local count
  local index

  count="$(wc -l < "$latency_file" | sed 's/[[:space:]]//g')"
  if [[ "$count" -eq 0 ]]; then
    printf "0.00"
    return
  fi
  index="$(awk -v count="$count" -v percentile="$percentile" 'BEGIN {
    value = int((percentile / 100) * count + 0.999999)
    if (value < 1) value = 1
    if (value > count) value = count
    print value
  }')"
  sed -n "${index}p" "$latency_file"
}

phase_summary_row() {
  local phase="$1"
  local elapsed_ms="$2"
  local total
  local success
  local errors
  local hits
  local misses
  local bypass
  local coalesced
  local qps
  local latency_file
  local avg
  local p50
  local p95
  local p99

  total="$(count_phase "$phase")"
  success="$(count_success "$phase")"
  errors="$((total - success))"
  hits="$(count_cache_status "$phase" "HIT")"
  misses="$(count_cache_status "$phase" "MISS")"
  bypass="$(count_cache_status "$phase" "BYPASS")"
  coalesced="$(count_cache_status "$phase" "COALESCED")"
  qps="$(awk -v success="$success" -v elapsed_ms="$elapsed_ms" \
    'BEGIN { if (elapsed_ms <= 0) printf "0.00"; else printf "%.2f", success / (elapsed_ms / 1000.0) }')"

  latency_file="$(mktemp)"
  awk -F '\t' -v phase="$phase" '$1 == phase && $4 > 0 { print $4 }' "$RESULTS_TSV" | sort -n > "$latency_file"
  avg="$(avg_latency "$latency_file")"
  p50="$(percentile_latency "$latency_file" 50)"
  p95="$(percentile_latency "$latency_file" 95)"
  p99="$(percentile_latency "$latency_file" 99)"
  rm -f "$latency_file"

  printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n" \
    "$phase" "$total" "$success" "$errors" "$qps" "$avg" "$p50" "$p95" "$p99" "$hits" "$coalesced" "$misses/$bypass"
}

write_report() {
  local cached_elapsed_ms="$1"
  local bypass_elapsed_ms="$2"

  {
    cat <<EOF
# LLM Gateway Cache Cost Benchmark

- Timestamp: ${TIMESTAMP}
- Gateway URL: ${GATEWAY_URL}
- Model: ${MODEL}
- Requests per phase: ${REQUESTS}
- Concurrency: ${CONCURRENCY}
- Temperature: ${TEMPERATURE}
- Top P: ${TOP_P}
- Prompt: ${PROMPT}

## Summary

| Phase | Total | 2xx | Errors | QPS | Avg ms | P50 ms | P95 ms | P99 ms | HIT | COALESCED | MISS/BYPASS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
EOF
    phase_summary_row "cache-hit" "$cached_elapsed_ms"
    phase_summary_row "cache-bypass" "$bypass_elapsed_ms"
    cat <<EOF

## Files

- Raw requests: \`${RESULTS_TSV}\`
- Curl errors: \`${ERROR_LOG}\`
- Metrics snapshot: \`${METRICS_TXT}\`

## Prometheus Queries

\`\`\`promql
sum(increase(gateway_cache_hit_total[5m]))
sum(increase(gateway_cache_miss_total[5m]))
sum(increase(gateway_cache_coalesced_total[5m]))
sum(increase(gateway_cost_usd_total[5m]))
sum(increase(gateway_cost_saved_usd_total[5m]))
sum by (direction, cache) (increase(gateway_tokens_total[5m]))
histogram_quantile(0.95, sum by (le, cache) (rate(gateway_latency_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le, cache) (rate(gateway_latency_seconds_bucket[5m])))
\`\`\`

## Interpretation Checklist

- Cache-hit phase should be dominated by \`HIT\` after warmup.
- With \`--no-warmup\`, the first phase should show one or a few \`MISS\` requests and many \`COALESCED\` requests under concurrent cold-start load.
- Cache-bypass phase should be dominated by \`BYPASS\`.
- \`gateway_cost_saved_usd_total\` should increase during cache hits.
- \`gateway_cost_usd_total\` should increase during bypassed upstream calls.
- If errors are non-zero, inspect status codes in the raw TSV and curl errors log before using the numbers.
EOF
  } > "$REPORT_MD"
}

echo -e "phase\tstatus\tcache\tlatency_ms" > "$RESULTS_TSV"
: > "$ERROR_LOG"

if ! curl -fsS "$GATEWAY_URL/actuator/health" >/dev/null; then
  echo "Gateway is not reachable at $GATEWAY_URL. Start it with the cache-cost-demo profile first." >&2
  exit 3
fi

if [[ "$WARMUP" == "true" ]]; then
  echo "Warming exact cache with one request" >&2
  request_once "warmup" "normal" >> "$RESULTS_TSV"
fi

CACHED_ELAPSED_MS="$(run_phase "cache-hit" "normal")"
BYPASS_ELAPSED_MS="$(run_phase "cache-bypass" "off")"

curl -fsS "$GATEWAY_URL/actuator/prometheus" > "$METRICS_TXT" || true
write_report "$CACHED_ELAPSED_MS" "$BYPASS_ELAPSED_MS"

echo "Benchmark complete"
echo "Report: $REPORT_MD"
echo "Raw results: $RESULTS_TSV"
echo "Metrics snapshot: $METRICS_TXT"
