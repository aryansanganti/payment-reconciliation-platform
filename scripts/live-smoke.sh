#!/usr/bin/env bash
set -euo pipefail

ledger() {
  docker compose exec -T postgres psql -U payment -d payment -Atqc "$1"
}

source_db() {
  docker compose exec -T source-postgres psql -U payments_source -d payment_source -Atqc "$1"
}

wait_for() {
  local expected=$1 actual
  shift
  for attempt in $(seq 1 30); do
    actual=$("$@")
    [[ "$actual" == "$expected" ]] && return 0
    sleep 1
  done
  printf 'Expected %s, got %s\n' "$expected" "$actual" >&2
  return 1
}

event_payload() {
  local kind=$1 id=$2 operation=$3 amount=$4
  printf '{"schema_version":1,"kind":"%s","event_id":"%s","transaction_id":"PAY-LIVE-CHECK","operation_id":"%s","amount_minor":%s,"currency":"USD","occurred_at":"2025-01-15T09:00:00Z"}' \
    "$kind" "$id" "$operation" "$amount"
}

base_url="http://127.0.0.1:${INGEST_PORT:-8089}"
url="$base_url/v1/events/payments"
capture=$(event_payload capture live-capture PAY-LIVE-CHECK 5000)
response=$(curl -fsS "$url" -H "Authorization: Bearer $INGEST_PAYMENTS_TOKEN" \
  -H 'Content-Type: application/json' --data "$capture")
python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["status"]=="accepted" and d["offset"]>=0' <<< "$response"
wait_for open ledger "select status from reconciliation where transaction_id = 'PAY-LIVE-CHECK'"
wait_for payments ledger "select r.source_name from ledger_events e join receipts r using (receipt_id) where e.event_id = 'live-capture'"

curl -fsS "$url" -H "Authorization: Bearer $INGEST_PAYMENTS_TOKEN" \
  -H 'Content-Type: application/json' --data "$capture" >/dev/null
wait_for 1 ledger "select count(*) from receipts where event_id = 'live-capture' and disposition = 'duplicate'"

# The source can commit while its extractor is stopped. Kafka delivery after
# restart acknowledges the original outbox row and resolves the incident.
docker compose stop extractor
settlement=$(event_payload settlement live-settlement PAY-LIVE-CHECK 5000)
source_db "insert into payment_outbox (event_id, transaction_id, feed, payload)
           values ('live-settlement', 'PAY-LIVE-CHECK', 'settlements', '$settlement'::jsonb)"
wait_for 1 source_db "select count(*) from payment_outbox where event_id = 'live-settlement' and published_at is null"
wait_for open ledger "select status from reconciliation where transaction_id = 'PAY-LIVE-CHECK'"
docker compose start extractor
wait_for matched ledger "select status from reconciliation where transaction_id = 'PAY-LIVE-CHECK'"
wait_for 1 source_db "select count(*) from payment_outbox where event_id = 'live-settlement' and published_at is not null"
wait_for open,matched ledger "select string_agg(to_status, ',' order by change_id) from reconciliation_history where transaction_id = 'PAY-LIVE-CHECK'"
printf 'Live HTTP ingestion, outbox restart, and incident history passed.\n'
