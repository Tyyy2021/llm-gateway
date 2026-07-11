#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
API_KEY="${API_KEY:-gw_test_key}"
OTHER_API_KEY="${OTHER_API_KEY:-gw_other_test_key}"
MODEL="${MODEL:-deepseek-chat}"
REQUESTS="${REQUESTS:-100}"
CONCURRENCY="${CONCURRENCY:-10}"
REPORT_DIR="${REPORT_DIR:-benchmark-results}"
CONNECT_TIMEOUT="${CONNECT_TIMEOUT:-2}"
MAX_TIME="${MAX_TIME:-15}"
RUN_TOKEN="${RUN_TOKEN:-run$(date -u +%Y%m%dT%H%M%SZ)${BASHPID}}"

TEMP_DIR=""

cleanup() {
  if [[ -n "$TEMP_DIR" && -d "$TEMP_DIR" ]]; then
    rm -f "$TEMP_DIR"/*
    rmdir "$TEMP_DIR" 2>/dev/null || true
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage: scripts/benchmark-semantic-cache.sh [options]

Runs a repeatable semantic-cache contract and performance benchmark.

Recommended setup:
  docker compose up -d redis prometheus grafana
  mvn spring-boot:run -Dspring-boot.run.profiles=semantic-cache-demo

Options:
  --url URL             Gateway base URL. Default: http://localhost:8080
  --api-key KEY         Primary tenant virtual key. Default: gw_test_key
  --other-api-key KEY   Isolation tenant virtual key. Default: gw_other_test_key
  --model MODEL         Model name. Default: deepseek-chat
  --requests N          Requests per performance phase. Default: 100
  --concurrency N       Concurrent workers. Default: 10
  --report-dir DIR      Output directory. Default: benchmark-results
  --run-token TOKEN     Alphanumeric run token used to isolate repeated runs.
  -h, --help            Show this help.

Outputs:
  <timestamp>-semantic-cache.tsv
  <timestamp>-semantic-cache.md
  <timestamp>-metrics-before.txt
  <timestamp>-metrics-after.txt
  <timestamp>-curl-errors.log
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
    --other-api-key)
      OTHER_API_KEY="$2"
      shift 2
      ;;
    --model)
      MODEL="$2"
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
    --run-token)
      RUN_TOKEN="$2"
      shift 2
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

for command_name in awk curl date mktemp rm rmdir sed sleep sort wc; do
  require_command "$command_name"
done

require_positive_int "--requests" "$REQUESTS"
require_positive_int "--concurrency" "$CONCURRENCY"

if ! [[ "$RUN_TOKEN" =~ ^[A-Za-z0-9]+$ ]]; then
  echo "--run-token must contain only letters and digits, got: $RUN_TOKEN" >&2
  exit 2
fi
if ! [[ "$MODEL" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "--model contains unsupported characters: $MODEL" >&2
  exit 2
fi

GATEWAY_URL="${GATEWAY_URL%/}"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
TEMP_DIR="$(mktemp -d)"
mkdir -p "$REPORT_DIR"

RESULTS_TSV="$REPORT_DIR/${TIMESTAMP}-semantic-cache.tsv"
REPORT_MD="$REPORT_DIR/${TIMESTAMP}-semantic-cache.md"
METRICS_BEFORE="$REPORT_DIR/${TIMESTAMP}-metrics-before.txt"
METRICS_AFTER="$REPORT_DIR/${TIMESTAMP}-metrics-after.txt"
ERROR_LOG="$REPORT_DIR/${TIMESTAMP}-curl-errors.log"

PROMPT_BASE="semantic cache evidence ${RUN_TOKEN} ${RUN_TOKEN} ${RUN_TOKEN} ${RUN_TOKEN}"
SEED_PROMPT="${PROMPT_BASE}."
HIT_PROMPT="${PROMPT_BASE}!"
OTHER_TENANT_PROMPT="${PROMPT_BASE}?"
CONTROL_TOKEN="control${RUN_TOKEN}"
UNRELATED_PROMPT="unrelated weather control ${CONTROL_TOKEN} ${CONTROL_TOKEN} ${CONTROL_TOKEN} ${CONTROL_TOKEN}"

now_ms() {
  date +%s%3N
}

header_value() {
  local headers_file="$1"
  local header_name="$2"
  awk -v header_name="$header_name" '
    {
      line = $0
      sub(/\r$/, "", line)
      separator = index(line, ":")
      if (separator == 0) {
        next
      }
      name = tolower(substr(line, 1, separator - 1))
      if (name == tolower(header_name)) {
        value = substr(line, separator + 1)
        sub(/^[[:space:]]+/, "", value)
        sub(/[[:space:]]+$/, "", value)
        print value
        found = 1
        exit
      }
    }
    END {
      if (!found) {
        print "NONE"
      }
    }
  ' "$headers_file"
}

request_once() {
  local phase="$1"
  local api_key="$2"
  local prompt="$3"
  local temperature="$4"
  local cache_mode="$5"
  local headers_file
  local payload
  local curl_output
  local exit_code
  local status
  local time_total
  local cache_status
  local semantic_status
  local served_by
  local provider
  local latency_ms
  local cache_header_args=()

  headers_file="$(mktemp "$TEMP_DIR/headers.XXXXXX")"
  payload="{\"model\":\"${MODEL}\",\"temperature\":${temperature},\"top_p\":0.2,\"messages\":[{\"role\":\"user\",\"content\":\"${prompt}\"}]}"
  if [[ "$cache_mode" == "off" ]]; then
    cache_header_args=(-H "x-gateway-cache: off")
  fi

  set +e
  curl_output="$(
    curl -sS \
      -o /dev/null \
      -D "$headers_file" \
      -w $'%{http_code}\t%{time_total}' \
      --connect-timeout "$CONNECT_TIMEOUT" \
      --max-time "$MAX_TIME" \
      -X POST "$GATEWAY_URL/v1/chat/completions" \
      -H "Authorization: Bearer $api_key" \
      -H "Content-Type: application/json" \
      "${cache_header_args[@]}" \
      --data "$payload" \
      2>>"$ERROR_LOG"
  )"
  exit_code=$?
  set -e

  if [[ "$exit_code" -eq 0 ]]; then
    status="${curl_output%%$'\t'*}"
    time_total="${curl_output#*$'\t'}"
    cache_status="$(header_value "$headers_file" "x-gateway-cache")"
    semantic_status="$(header_value "$headers_file" "x-gateway-semantic-cache")"
    served_by="$(header_value "$headers_file" "x-gateway-served-by")"
    provider="$(header_value "$headers_file" "x-gateway-provider")"
    cache_status="${cache_status^^}"
    semantic_status="${semantic_status^^}"
    served_by="${served_by,,}"
  else
    status="curl_${exit_code}"
    time_total="0"
    cache_status="ERROR"
    semantic_status="ERROR"
    served_by="error"
    provider="NONE"
  fi
  rm -f "$headers_file"

  latency_ms="$(awk -v seconds="$time_total" 'BEGIN { printf "%.3f", seconds * 1000 }')"
  printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\n" \
    "$phase" "$status" "$cache_status" "$semantic_status" "$served_by" "$provider" "$latency_ms"
}

contract_failure() {
  echo "Semantic cache response contract failed: $1" >&2
  exit 4
}

metrics_failure() {
  echo "Semantic cache metrics contract failed: $1" >&2
  exit 5
}

assert_row() {
  local row="$1"
  local expected_phase="$2"
  local expected_cache="$3"
  local expected_semantic="$4"
  local expected_served_by="$5"
  local expected_provider="$6"
  local phase
  local status
  local cache_status
  local semantic_status
  local served_by
  local provider
  local latency_ms

  IFS=$'\t' read -r phase status cache_status semantic_status served_by provider latency_ms <<< "$row"
  [[ "$phase" == "$expected_phase" ]] || contract_failure "$expected_phase phase was $phase"
  [[ "$status" =~ ^2[0-9][0-9]$ ]] || contract_failure "$expected_phase status was $status"
  [[ "$cache_status" == "$expected_cache" ]] || contract_failure "$expected_phase cache was $cache_status"
  [[ "$semantic_status" == "$expected_semantic" ]] || contract_failure "$expected_phase semantic status was $semantic_status"
  [[ "$served_by" == "$expected_served_by" ]] || contract_failure "$expected_phase served-by was $served_by"
  [[ "$provider" == "$expected_provider" ]] || contract_failure "$expected_phase provider was $provider"
}

run_contract_request() {
  local phase="$1"
  local api_key="$2"
  local prompt="$3"
  local temperature="$4"
  local cache_mode="$5"
  local expected_cache="$6"
  local expected_semantic="$7"
  local expected_served_by="$8"
  local expected_provider="$9"
  local row

  row="$(request_once "$phase" "$api_key" "$prompt" "$temperature" "$cache_mode")"
  printf "%s\n" "$row" >> "$RESULTS_TSV"
  assert_row "$row" "$phase" "$expected_cache" "$expected_semantic" "$expected_served_by" "$expected_provider"
}

run_phase() {
  local phase="$1"
  local api_key="$2"
  local prompt="$3"
  local temperature="$4"
  local cache_mode="$5"
  local start_ms
  local end_ms
  local running=0

  echo "Running phase: $phase ($REQUESTS requests, concurrency $CONCURRENCY)" >&2
  start_ms="$(now_ms)"
  for ((request_index = 1; request_index <= REQUESTS; request_index += 1)); do
    request_once "$phase" "$api_key" "$prompt" "$temperature" "$cache_mode" >> "$RESULTS_TSV" &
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

assert_phase() {
  local phase="$1"
  local expected_cache="$2"
  local expected_semantic="$3"
  local expected_served_by="$4"
  local expected_provider="$5"
  local total
  local valid

  total="$(awk -F '\t' -v phase="$phase" '$1 == phase { count += 1 } END { print count + 0 }' "$RESULTS_TSV")"
  valid="$(awk -F '\t' \
    -v phase="$phase" \
    -v cache="$expected_cache" \
    -v semantic="$expected_semantic" \
    -v served_by="$expected_served_by" \
    -v provider="$expected_provider" \
    '$1 == phase && $2 ~ /^2[0-9][0-9]$/ && $3 == cache && $4 == semantic && $5 == served_by && $6 == provider { count += 1 }
     END { print count + 0 }' "$RESULTS_TSV")"

  if [[ "$total" -ne "$REQUESTS" || "$valid" -ne "$REQUESTS" ]]; then
    awk -F '\t' \
      -v phase="$phase" \
      -v cache="$expected_cache" \
      -v semantic="$expected_semantic" \
      -v served_by="$expected_served_by" \
      -v provider="$expected_provider" \
      '$1 == phase && !($2 ~ /^2[0-9][0-9]$/ && $3 == cache && $4 == semantic && $5 == served_by && $6 == provider)' \
      "$RESULTS_TSV" >&2
    contract_failure "$phase had $valid valid rows out of $total; expected $REQUESTS"
  fi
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
  local expected_cache="$3"
  local total
  local success
  local errors
  local cache_count
  local qps
  local latency_file
  local avg
  local p50
  local p95
  local p99

  total="$(count_phase "$phase")"
  success="$(count_success "$phase")"
  errors="$((total - success))"
  cache_count="$(count_cache_status "$phase" "$expected_cache")"
  qps="$(awk -v success="$success" -v elapsed_ms="$elapsed_ms" \
    'BEGIN { if (elapsed_ms <= 0) printf "0.00"; else printf "%.2f", success / (elapsed_ms / 1000.0) }')"

  latency_file="$(mktemp "$TEMP_DIR/latency.XXXXXX")"
  awk -F '\t' -v phase="$phase" '$1 == phase && $7 > 0 { print $7 }' "$RESULTS_TSV" | sort -n > "$latency_file"
  avg="$(avg_latency "$latency_file")"
  p50="$(percentile_latency "$latency_file" 50)"
  p95="$(percentile_latency "$latency_file" 95)"
  p99="$(percentile_latency "$latency_file" 99)"
  rm -f "$latency_file"

  printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s %s |\n" \
    "$phase" "$total" "$success" "$errors" "$qps" "$avg" "$p50" "$p95" "$p99" "$cache_count" "$expected_cache"
}

metric_sum() {
  local file="$1"
  local metric="$2"
  local required_label="${3:-}"
  awk -v metric="$metric" -v required_label="$required_label" '
    $1 ~ ("^" metric "(\\{|$)") && (required_label == "" || index($1, required_label) > 0) {
      sum += $2
    }
    END { printf "%.12f", sum + 0 }
  ' "$file"
}

metric_delta() {
  local metric="$1"
  local required_label="${2:-}"
  local before
  local after
  before="$(metric_sum "$METRICS_BEFORE" "$metric" "$required_label")"
  after="$(metric_sum "$METRICS_AFTER" "$metric" "$required_label")"
  awk -v before="$before" -v after="$after" 'BEGIN { printf "%.12f", after - before }'
}

is_greater_or_equal() {
  local actual="$1"
  local expected="$2"
  awk -v actual="$actual" -v expected="$expected" 'BEGIN { exit !(actual >= expected) }'
}

is_positive() {
  local actual="$1"
  awk -v actual="$actual" 'BEGIN { exit !(actual > 0) }'
}

write_report() {
  local semantic_elapsed_ms="$1"
  local bypass_elapsed_ms="$2"
  local hit_decisions="$3"
  local miss_decisions="$4"
  local bypass_decisions="$5"
  local similarity_hit_count="$6"
  local saved_cost="$7"
  local actual_cost="$8"
  local entries_after="$9"

  {
    cat <<EOF
# LLM Gateway Semantic Cache Benchmark

## Environment

| Item | Value |
| --- | --- |
| Timestamp | ${TIMESTAMP} |
| Gateway URL | ${GATEWAY_URL} |
| Spring profile | \`semantic-cache-demo\` |
| Model | \`${MODEL}\` |
| Provider | \`mock-semantic\` with fixed 50 ms delay |
| Embedding | \`local-lexical-v1\` |
| Vector store | In-memory |
| Run token | \`${RUN_TOKEN}\` |
| Requests per performance phase | ${REQUESTS} |
| Concurrency | ${CONCURRENCY} |

## Contract Evidence

| Scenario | Expected cache | Observed | Result |
| --- | --- | ---: | --- |
| Seed request | \`SEMANTIC_MISS\`, provider served | $(count_cache_status "seed" "SEMANTIC_MISS") | PASS |
| Equivalent prompt | \`SEMANTIC_HIT\`, cache served, no provider header | $(count_cache_status "semantic-hit" "SEMANTIC_HIT") | PASS |
| Explicit cache off | \`BYPASS\`, provider served | $(count_cache_status "cache-bypass" "BYPASS") | PASS |
| Unrelated prompt | \`SEMANTIC_MISS\` | $(count_cache_status "unrelated-control" "SEMANTIC_MISS") | PASS |
| High temperature | \`SEMANTIC_BYPASS\` | $(count_cache_status "temperature-control" "SEMANTIC_BYPASS") | PASS |
| Other tenant | \`SEMANTIC_MISS\` | $(count_cache_status "tenant-control" "SEMANTIC_MISS") | PASS |

## Performance Summary

| Phase | Total | 2xx | Errors | QPS | Avg ms | P50 ms | P95 ms | P99 ms | Cache status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
EOF
    phase_summary_row "semantic-hit" "$semantic_elapsed_ms" "SEMANTIC_HIT"
    phase_summary_row "cache-bypass" "$bypass_elapsed_ms" "BYPASS"
    cat <<EOF

## Cost And Metrics Delta

| Metric | Delta / Value |
| --- | ---: |
| Semantic hit decisions | ${hit_decisions} |
| Semantic miss decisions | ${miss_decisions} |
| Semantic bypass decisions | ${bypass_decisions} |
| Hit similarity observations | ${similarity_hit_count} |
| Estimated saved cost, USD | ${saved_cost} |
| Bypass actual cost, USD | ${actual_cost} |
| Live semantic entries after run | ${entries_after} |

## Generated Files

- Raw requests: \`${RESULTS_TSV}\`
- Curl errors: \`${ERROR_LOG}\`
- Metrics before: \`${METRICS_BEFORE}\`
- Metrics after: \`${METRICS_AFTER}\`

## Interpretation

- The seed request reached the priced mock provider and populated the semantic cache.
- A distinct exact-cache key with the same lexical tokens was served from semantic cache without a provider header.
- The bypass phase reached the provider and supplied the actual latency and cost baseline.
- Saved-cost metrics increased only for semantic hits, while actual-cost metrics increased for bypassed provider calls.
- Tenant, temperature, and unrelated-prompt controls did not reuse the seeded semantic response.

## Limitations

This is a local gateway-infrastructure benchmark. It uses a deterministic lexical embedding, an in-memory vector store, and a mock provider with a fixed delay. Do not present these numbers as external-model throughput or production semantic-retrieval quality.
EOF
  } > "$REPORT_MD"
}

printf "phase\tstatus\tcache\tsemantic\tserved_by\tprovider\tlatency_ms\n" > "$RESULTS_TSV"
: > "$ERROR_LOG"

if ! curl -fsS "$GATEWAY_URL/actuator/health" >/dev/null; then
  echo "Gateway is not reachable at $GATEWAY_URL. Start it with the semantic-cache-demo profile first." >&2
  exit 3
fi

curl -fsS "$GATEWAY_URL/actuator/prometheus" > "$METRICS_BEFORE" || metrics_failure "could not capture metrics before the run"

echo "Checking seed semantic miss" >&2
run_contract_request \
  "seed" "$API_KEY" "$SEED_PROMPT" "0.2" "normal" \
  "SEMANTIC_MISS" "MISS" "provider" "mock-semantic"

SEMANTIC_ELAPSED_MS="$(run_phase "semantic-hit" "$API_KEY" "$HIT_PROMPT" "0.2" "normal")"
assert_phase "semantic-hit" "SEMANTIC_HIT" "HIT" "cache" "NONE"

BYPASS_ELAPSED_MS="$(run_phase "cache-bypass" "$API_KEY" "$HIT_PROMPT" "0.2" "off")"
assert_phase "cache-bypass" "BYPASS" "NONE" "provider" "mock-semantic"

echo "Checking unrelated prompt control" >&2
run_contract_request \
  "unrelated-control" "$API_KEY" "$UNRELATED_PROMPT" "0.2" "normal" \
  "SEMANTIC_MISS" "MISS" "provider" "mock-semantic"

echo "Checking high-temperature control" >&2
run_contract_request \
  "temperature-control" "$API_KEY" "$HIT_PROMPT" "0.9" "normal" \
  "SEMANTIC_BYPASS" "BYPASS" "provider" "mock-semantic"

echo "Checking tenant-isolation control" >&2
run_contract_request \
  "tenant-control" "$OTHER_API_KEY" "$OTHER_TENANT_PROMPT" "0.2" "normal" \
  "SEMANTIC_MISS" "MISS" "provider" "mock-semantic"

sleep 1
curl -fsS "$GATEWAY_URL/actuator/prometheus" > "$METRICS_AFTER" || metrics_failure "could not capture metrics after the run"

HIT_DECISIONS="$(metric_delta "gateway_semantic_cache_decisions_total" 'decision="hit"')"
MISS_DECISIONS="$(metric_delta "gateway_semantic_cache_decisions_total" 'decision="miss"')"
BYPASS_DECISIONS="$(metric_delta "gateway_semantic_cache_decisions_total" 'decision="bypass"')"
SIMILARITY_HIT_COUNT="$(metric_delta "gateway_semantic_cache_similarity_count" 'result="hit"')"
SAVED_COST="$(metric_delta "gateway_cost_saved_usd_total" 'cache="SEMANTIC_HIT"')"
ACTUAL_COST="$(metric_delta "gateway_cost_usd_total" 'cache="BYPASS"')"
ENTRIES_AFTER="$(metric_sum "$METRICS_AFTER" "gateway_semantic_cache_entries")"
LOOKUP_BUCKETS="$(metric_sum "$METRICS_AFTER" "gateway_semantic_cache_lookup_duration_seconds_bucket" 'result="hit"')"

is_greater_or_equal "$HIT_DECISIONS" "$REQUESTS" || metrics_failure "hit decision delta $HIT_DECISIONS is below $REQUESTS"
is_greater_or_equal "$MISS_DECISIONS" "3" || metrics_failure "miss decision delta $MISS_DECISIONS is below 3"
is_greater_or_equal "$BYPASS_DECISIONS" "1" || metrics_failure "bypass decision delta $BYPASS_DECISIONS is below 1"
is_greater_or_equal "$SIMILARITY_HIT_COUNT" "$REQUESTS" || metrics_failure "hit similarity count $SIMILARITY_HIT_COUNT is below $REQUESTS"
is_positive "$SAVED_COST" || metrics_failure "semantic saved cost did not increase"
is_positive "$ACTUAL_COST" || metrics_failure "bypass actual cost did not increase"
is_greater_or_equal "$ENTRIES_AFTER" "1" || metrics_failure "semantic entry gauge is below 1"
is_positive "$LOOKUP_BUCKETS" || metrics_failure "semantic lookup histogram buckets are missing"

write_report \
  "$SEMANTIC_ELAPSED_MS" \
  "$BYPASS_ELAPSED_MS" \
  "$HIT_DECISIONS" \
  "$MISS_DECISIONS" \
  "$BYPASS_DECISIONS" \
  "$SIMILARITY_HIT_COUNT" \
  "$SAVED_COST" \
  "$ACTUAL_COST" \
  "$ENTRIES_AFTER"

echo "Semantic cache benchmark complete"
echo "Report: $REPORT_MD"
echo "Raw results: $RESULTS_TSV"
echo "Metrics before: $METRICS_BEFORE"
echo "Metrics after: $METRICS_AFTER"
