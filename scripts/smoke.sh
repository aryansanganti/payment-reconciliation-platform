#!/usr/bin/env bash
set -euo pipefail

sql() {
  docker compose exec -T postgres psql -U payment -d payment -Atqc "$1"
}

expect_sql() {
  local statement=$1 expected=$2 actual
  for attempt in $(seq 1 30); do
    actual=$(sql "$statement")
    if [[ "$actual" == "$expected" ]]; then
      return 0
    fi
    sleep 1
  done
  printf 'Expected %s, got %s for %s\n' "$expected" "$actual" "$statement" >&2
  return 1
}

# Seed a fresh Compose database and wait for Kafka ingestion to settle.
expect_sql "select count(*) from receipts" "0"
docker compose exec -T worker python -m payment.cli demo initial
expect_sql "select count(*) from receipts" "51"
expect_sql "select count(*) from ledger_events" "49"
expect_sql "select count(*) from reconciliation where status = 'open'" "5"
expect_sql "select count(*) from receipts where disposition = 'quarantined'" "1"

# Publish while the consumer is down. Kafka must deliver after restart.
docker compose stop worker
docker compose run --rm --no-deps worker demo late
expect_sql "select status from reconciliation where transaction_id = 'PAY-1024'" "open"
docker compose start worker
expect_sql "select status from reconciliation where transaction_id = 'PAY-1024'" "matched"
expect_sql "select count(*) from ledger_events" "50"
expect_sql "select count(*) from receipts" "52"
printf 'Compose smoke passed.\n'
