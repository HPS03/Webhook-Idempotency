#!/usr/bin/env bash
# Verifies a load-test run against the database and metrics, then writes a markdown report.
#   ./load-test/verify.sh <RUN_ID>
# Needs the docker-compose stack running (uses docker exec into postgres and kafka).
set -euo pipefail
RUN_ID=${1:?usage: verify.sh <RUN_ID>}
DIR="$(cd "$(dirname "$0")" && pwd)"
SUMMARY="$DIR/results/summary-$RUN_ID.json"
REPORT="$DIR/results/report-$RUN_ID.md"
PROCESSOR=${PROCESSOR_URL:-http://localhost:8081}

sql() { docker exec wh-postgres psql -U webhooks -d webhooks -tAc "$1"; }
# Total lag of the processor's consumer group. Prints "unknown" if the group could not be read,
# so an error or empty output is never mistaken for "lag 0".
lag() { docker exec wh-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
          --describe --group event-processor 2>/dev/null \
        | awk '$2 == "payment-events" && $6 ~ /^[0-9]+$/ {s+=$6; n++} END {print (n > 0 ? s : "unknown")}'; }
metric() { curl -s "$PROCESSOR/actuator/prometheus" | awk -v n="$1" -v l="$2" '$0 ~ "^"n && index($0, l) {s+=$NF} END {printf "%d", s}'; }

echo "Waiting for the processor to drain payment-events..."
start=$(date +%s)
until [ "$(lag)" = "0" ]; do
  if [ $(( $(date +%s) - start )) -gt 600 ]; then echo "Timed out waiting for lag 0 (last: $(lag))"; exit 1; fi
  sleep 1
done
drain_s=$(( $(date +%s) - start ))
# Lag 0 means offsets are committed (manual ack = after the DB commit). Then wait for the outbox relay.
until [ "$(sql "SELECT count(*) FROM outbox_events WHERE published_at IS NULL")" = "0" ]; do sleep 1; done

j() { python3 -c "import json,sys; d=json.load(open('$SUMMARY'))['metrics']; print($1)"; }
total=$(j "int(d['http_reqs']['count'])")
originals=$(j "int(d['webhooks_original']['count'])")
dups=$(j "int(d['webhooks_duplicate']['count'])")
failed=$(j "round(d['http_req_failed']['value']*100, 3)")
rps=$(j "round(d['http_reqs']['rate'])")
p50=$(j "round(d['http_req_duration']['med'], 1)")
p95=$(j "round(d['http_req_duration']['p(95)'], 1)")
p99=$(j "round(d['http_req_duration']['p(99)'], 1)")
pmax=$(j "round(d['http_req_duration']['max'], 1)")

orders=$(sql "SELECT count(*) FROM orders WHERE id LIKE 'ord\\_${RUN_ID}\\_%'")
processed=$(sql "SELECT count(*) FROM processed_events WHERE event_id LIKE 'evt\\_${RUN_ID}\\_%'")
double=$(sql "SELECT count(*) FROM orders WHERE id LIKE 'ord\\_${RUN_ID}\\_%' AND version > 1")
not_paid=$(sql "SELECT count(*) FROM orders WHERE id LIKE 'ord\\_${RUN_ID}\\_%' AND status <> 'PAID'")
outbox=$(sql "SELECT count(*) FROM outbox_events WHERE aggregate_id LIKE 'ord\\_${RUN_ID}\\_%'")
published=$(sql "SELECT count(*) FROM outbox_events WHERE aggregate_id LIKE 'ord\\_${RUN_ID}\\_%' AND published_at IS NOT NULL")
dlq=$(sql "SELECT count(*) FROM dead_letter_events WHERE event_id LIKE 'evt\\_${RUN_ID}\\_%'")
blocked_redis=$(( $(metric duplicates_blocked_total 'layer="redis"') - ${BLOCKED_REDIS_BEFORE:-0} ))
blocked_db=$(( $(metric duplicates_blocked_total 'layer="db"') - ${BLOCKED_DB_BEFORE:-0} ))

pass() { [ "$1" = "$2" ] && echo "PASS" || echo "**FAIL**"; }
cat > "$REPORT" <<MD
# Load test report: run \`$RUN_ID\`

| Traffic | |
|---|---|
| Webhooks sent | $total ($originals unique + $dups duplicates) |
| Throughput | $rps req/s |
| HTTP errors | $failed % |
| Ingestion latency p50 / p95 / **p99** / max | $p50 / $p95 / **$p99** / $pmax ms |
| Processor drain time after the last request | ${drain_s}s |

| Correctness check | Expected | Actual | |
|---|---|---|---|
| Orders created | $originals | $orders | $(pass "$originals" "$orders") |
| Events recorded in processed_events | $originals | $processed | $(pass "$originals" "$processed") |
| **Orders processed more than once** (version > 1) | 0 | **$double** | $(pass 0 "$double") |
| Orders not in PAID | 0 | $not_paid | $(pass 0 "$not_paid") |
| Outbox events (one per transition) | $originals | $outbox | $(pass "$originals" "$outbox") |
| Outbox events published to order-events | $originals | $published | $(pass "$originals" "$published") |
| Dead letters | 0 | $dlq | $(pass 0 "$dlq") |
| Duplicates blocked by Redis (Layer 1) + DB (Layer 3) | $dups | $((blocked_redis + blocked_db)) ($blocked_redis + $blocked_db) | $(pass "$dups" "$((blocked_redis + blocked_db))") |
MD
cat "$REPORT"
grep -q '\*\*FAIL\*\*' "$REPORT" && exit 1 || exit 0
