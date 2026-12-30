#!/usr/bin/env bash
# Runs the k6 load test inside the compose network, then verifies the results.
#   ./load-test/run.sh                      # 50k webhooks, 30% duplicates, 50 VUs
#   TOTAL=10000 VUS=20 ./load-test/run.sh   # smaller run
# Start the stack first: docker compose up -d --build
set -euo pipefail
cd "$(dirname "$0")/.."
RUN_ID=${RUN_ID:-$(date +%s)}
mkdir -p load-test/results
# Snapshot the processor's duplicate counters so the report shows this run's numbers only.
m() { curl -s "${PROCESSOR_URL:-http://localhost:8081}/actuator/prometheus" | awk -v l="$1" '/^duplicates_blocked_total/ && index($0, l) {s+=$NF} END {printf "%d", s}'; }
export BLOCKED_REDIS_BEFORE=$(m 'layer="redis"') BLOCKED_DB_BEFORE=$(m 'layer="db"')
# --no-deps: never let `compose run` start or RECREATE the services under test. Without it,
# any difference in compose config (an override file, an env var) makes Compose recreate
# webhook-ingestion mid-test, and clients see DNS failures while the container is replaced.
docker compose --profile loadtest run --rm --no-deps \
  -e RUN_ID="$RUN_ID" -e TOTAL="${TOTAL:-50000}" -e VUS="${VUS:-50}" -e DUP_PERCENT="${DUP_PERCENT:-30}" \
  k6 run --summary-export="/scripts/results/summary-$RUN_ID.json" /scripts/webhooks.js || true
./load-test/verify.sh "$RUN_ID"
