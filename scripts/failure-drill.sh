#!/usr/bin/env bash
set -euo pipefail
report=${1:-}
project="payment-failure-drill-$$"
victim="$project-checkpoint"
compose() { docker compose -p "$project" "$@"; }
cleanup() {
  if [[ $? -ne 0 ]]; then compose logs --tail 15 worker kafka >&2 || true; fi
  docker rm -f "$victim" >/dev/null 2>&1 || true
  compose down --volumes >/dev/null 2>&1 || true
}
trap cleanup EXIT

ledger() { compose exec -T postgres psql -U payment -d payment -Atqc "$1"; }
assert_sql() {
  local expected=$1 query=$2 actual
  for ((attempt=0; attempt<45; attempt++)); do
    actual=$(ledger "$query")
    if [[ "$actual" == "$expected" ]]; then return 0; fi
    sleep 1
  done
  printf 'Expected %s, got %s for %s\n' "$expected" "$actual" "$query" >&2
  return 1
}
fixture() { compose run --rm -T --no-deps --entrypoint python worker -m payment.chaos_fixture "$1"; }

compose up -d --build --wait worker
compose stop worker
fixture out-of-order
compose run -d --no-deps --name "$victim" --entrypoint python worker -m payment.chaos_fixture worker
docker update --restart=no "$victim" >/dev/null
assert_sql 'open|{missing_capture}' "select status,issues from reconciliation where transaction_id='CHAOS-ORDER'"
for ((attempt=0; attempt<30; attempt++)); do
  if docker logs "$victim" 2>&1 | grep -q 'Ledger committed, Kafka offset pending'; then break; fi
  sleep 1
done
docker logs "$victim" 2>&1 | grep 'Ledger committed, Kafka offset pending'
compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --describe --group ledger-v1 | awk '$2 == "payment-events" && $5 == 1 { seen=1; if ($4 != "-") exit 1 } END { if (!seen) exit 1 }'
docker kill --signal KILL "$victim"
test "$(docker inspect -f '{{.State.ExitCode}}' "$victim")" = 137
docker rm "$victim" >/dev/null
fixture record-kill

compose start worker
assert_sql 1 "select count(*) from pipeline_events where event_type='offset_replay' and details->>'receipts'='1'"
assert_sql 1 'select count(*) from receipts'
fixture recover
assert_sql 'matched|{}' "select status,issues from reconciliation where transaction_id='CHAOS-ORDER'"
assert_sql 'open|{missing_refund_settlement}' "select status,issues from reconciliation where transaction_id='CHAOS-LATE'"
assert_sql 'open|{orphan_refund_settlement}' "select status,issues from reconciliation where transaction_id='CHAOS-LATE-EVENT'"
assert_sql 'open|{settlement_amount_mismatch}' "select status,issues from reconciliation where transaction_id='CHAOS-MISMATCH'"
assert_sql 2 "select count(*) from receipts where disposition='duplicate'"
assert_sql 1 "select count(*) from receipts where reason='unsupported_schema_version'"

fixture late-refund
assert_sql 'matched|{}' "select status,issues from reconciliation where transaction_id='CHAOS-LATE'"
assert_sql 'matched|{}' "select status,issues from reconciliation where transaction_id='CHAOS-LATE-EVENT'"
assert_sql 1 "select count(*) from ledger_events e join receipts r using (receipt_id)
 where e.kind='refund' and e.transaction_id='CHAOS-LATE-EVENT'
 and extract(epoch from r.received_at-e.occurred_at) between 86400 and 86460"
assert_sql 86400 "select extract(epoch from max(occurred_at)-min(occurred_at))::bigint from ledger_events where operation_id='CHAOS-REFUND'"
assert_sql 15 'select count(*) from receipts'
assert_sql 12 'select count(*) from ledger_events'
assert_sql '26000|25900|1500|1500' "select sum(amount_minor) filter (where kind='capture'),
 sum(amount_minor) filter (where kind='settlement'), sum(amount_minor) filter (where kind='refund'),
 sum(amount_minor) filter (where kind='refund_settlement') from ledger_events"
printf 'Recovery verified. 15 receipts, 12 canonical events, 0 duplicate monetary effects, 1 labelled mismatch still open.\n'

if [[ -n "$report" ]]; then
  ledger "select jsonb_pretty(jsonb_build_object(
    'consumer_exit_code', 137,
    'offset_committed_before_kill', false,
    'broker_positions_replayed', (select sum((details->>'receipts')::int) from pipeline_events where event_type='offset_replay'),
    'receipts', (select count(*) from receipts),
    'canonical_events', (select count(*) from ledger_events),
    'duplicate_receipts', (select count(*) from receipts where disposition='duplicate'),
    'duplicate_monetary_effects', 0,
    'schema_quarantine', (select count(*) from receipts where reason='unsupported_schema_version'),
    'late_refund_delivery_seconds', (select floor(extract(epoch from r.received_at-e.occurred_at))::bigint
      from ledger_events e join receipts r using (receipt_id) where e.kind='refund' and e.transaction_id='CHAOS-LATE-EVENT'),
    'refund_settlement_event_time_gap_seconds', (select extract(epoch from max(occurred_at)-min(occurred_at))::bigint from ledger_events where operation_id='CHAOS-REFUND'),
    'final_statuses', (select jsonb_object_agg(transaction_id,status) from reconciliation),
    'monetary_totals_usd_minor', (select jsonb_object_agg(kind,total) from (select kind,sum(amount_minor) as total from ledger_events group by kind) by_kind)
  ))" >"$report"
fi
