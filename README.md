# Payment Reconciliation Platform

[![Pipeline CI](https://github.com/aryansanganti/payment-reconciliation-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/aryansanganti/payment-reconciliation-platform/actions/workflows/ci.yml)

A local data engineering project that matches payment and settlement events, isolates invalid records, and exposes the receipts behind each exception.

## Project at a glance

- **1 million simulated transactions.** Detected all 1,000 labelled discrepancies with zero false positives.
- **100,000 duplicate deliveries and replays.** Zero duplicate monetary effects. The separate SIGKILL drill verified recovery after PostgreSQL committed and before Kafka acknowledged the offset.
- **22.905 s full rebuild vs 1.595 ms incremental SQL recompute.** Same dataset and SQL rules, with 50 changed transactions. [Benchmark methodology and raw measurements](docs/engineering/processing-cost.md)
- **40 automated tests.** Includes the ledger, recovery logic, and evidence selection. [Failure drill report](reports/failure-drill.json) · [Investigator evaluation](reports/investigator-evaluation.json) · [Engineering articles](#engineering-articles)

### 60-second walkthrough

[Watch the recovery demo](docs/media/recovery-demo.mp4). Follow a missing refund settlement from an open exception through worker restart to a matched transaction with receipt evidence and status history.

![Streamlit dashboard showing five open exceptions with findings and captured and settled amounts](docs/media/dashboard.png)

### Architecture

```mermaid
flowchart LR
    HTTP["Authenticated payment feeds"] --> Kafka["Kafka"]
    Outbox["PostgreSQL source outbox"] --> Extractor["Outbox extractor"]
    Extractor --> Kafka
    Kafka --> Worker["Reconciliation worker"]
    Worker --> Ledger["PostgreSQL ledger, receipts, quarantine"]
    Worker -. "Commit offsets after ledger commit" .-> Kafka
    Ledger --> Dashboard["Streamlit dashboard"]
    Ledger --> Spark["PySpark archive"]
    Spark --> Delta["Delta Lake on S3"]
    Ledger --> DBT["dbt quality checks"]
    Airflow["Airflow"] --> Spark
    Airflow --> DBT
    DBT --> Evidence["Read-only incident evidence"]
    Ledger --> Evidence
    Evidence --> Gemini["Gemini evidence selection"]
    Gemini --> Investigator["Investigator CLI"]
```

## Start and stop

    docker compose up -d --wait
    docker compose exec worker python -m payment.cli demo initial

Stop the stack when finished.

    docker compose down

Named volumes preserve Kafka offsets, the ledger, and the archive. The first startup downloads and builds missing images. Add `--build` after changing source.

- [Streamlit](http://localhost:8501) for reconciliation and receipt evidence.
- [Airflow](http://localhost:8088) for scheduled Delta exports and dbt checks. Standalone access details are in `docker compose logs airflow`. Set `AIRFLOW_PORT` in `.env` to change the host port.
- [Grafana](http://localhost:3000/d/payment-reliability/payment-reliability) for pipeline metrics. Local credentials are `admin` / `admin`.
- [Prometheus](http://localhost:9090/alerts) and [Alertmanager](http://localhost:9093) for alert status.

For a quick Kafka and PostgreSQL run, use `docker compose up -d --build --wait worker`.

## Demo

1. Publish the initial batch. It yields 19 matched transactions, five open exceptions, one ignored duplicate, and one quarantined schema change.
2. Open **Transaction queue**. Review `PAY-1012` for a settlement amount mismatch and `PAY-1024` for a missing refund settlement.
3. Publish the late refund settlement. `PAY-1024` moves to **Matched** and keeps its original capture and refund evidence.
4. Open **Data quality** to see the schema quarantine. Alerts appear after their evaluation window.

Republishing the seed creates new Kafka receipts while preserving the canonical ledger.

```sh
docker compose exec worker python -m payment.cli demo late
docker compose exec worker python -m payment.cli backfill 2025-01-15
docker compose exec airflow /opt/airflow/jobs/bin/python -m payment.archive --inspect
```

Airflow runs every five minutes. Run the checks or export on demand with the same Python environment.

    docker compose exec airflow /opt/airflow/jobs/bin/python -m payment.quality
    docker compose exec airflow /opt/airflow/jobs/bin/python -m payment.archive

Set `ALERT_WEBHOOK_URL` in `.env` to deliver Alertmanager JSON to a team receiver. With the default configuration, Docker logs show alert delivery. Set `GEMINI_API_KEY` to enable the dashboard’s **Generate Gemini summary** action. The action gives its tool only the selected transaction’s evidence and validates cited receipt IDs. Set `GEMINI_MODEL` to override `gemini-3.8-flash`. Gemini receives derived evidence and receipt numbers. Ledger summaries work offline.

## Connect live sources

Run either feed adapter or both. Kafka and the ledger worker process events continuously.

### HTTP event feeds

Use the payments endpoint for captures and refunds. Use the settlements endpoint for initial and refund settlements. Each feed has its own bearer token.

```sh
export INGEST_PAYMENTS_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
export INGEST_SETTLEMENTS_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
docker compose --profile live up -d --build --wait worker ingestion

curl --fail-with-body http://127.0.0.1:8089/v1/events/payments \
  -H "Authorization: Bearer $INGEST_PAYMENTS_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"schema_version":1,"event_id":"capture-live-1","transaction_id":"live-1","operation_id":"live-1","kind":"capture","amount_minor":5000,"currency":"USD","occurred_at":"2025-01-15T09:00:00Z"}'
```

A 202 response includes the Kafka partition and offset. The ledger processes records asynchronously. On 503, retry the same event ID. Authenticated malformed records are stored in quarantine. The API binds to localhost by default. Its schema is at [port 8089](http://localhost:8089/docs).

### PostgreSQL transactional outbox

```sh
docker compose --profile extract up -d --build --wait worker extractor
docker compose exec -T source-postgres psql -U payments_source -d payment_source <<'SQL'
INSERT INTO payment_outbox (event_id, transaction_id, feed, payload)
VALUES (
    'settlement-live-1', 'live-1', 'settlements',
    '{"schema_version":1,"event_id":"settlement-live-1","transaction_id":"live-1","operation_id":"live-1","kind":"settlement","amount_minor":5000,"currency":"USD","occurred_at":"2025-01-15T09:02:00Z"}'
);
SQL
```

Apply [the outbox schema](source/outbox.sql) to an upstream PostgreSQL database and set `SOURCE_DATABASE_URL` to point the extractor at it. Write each outbox row in the same transaction as its business change. The extractor wakes on commit notifications and polls as a fallback. It marks rows published after Kafka acknowledges the batch. An interrupted batch can replay using the original event IDs.

Review `live-1` in the dashboard to see the match and its status history. Stop both adapters with `docker compose --profile live --profile extract down`.

## How the pipeline works

1. Kafka events use transaction ID keys. PostgreSQL records each broker position once and deduplicates canonical records by envelope ID and business operation.
2. The worker commits Kafka offsets after the ledger transaction commits. Replayed broker positions are safe to consume again. Invalid records retain their raw receipts and quarantine reason.
3. SQL compares each capture and refund to its matching settlement operation. It rechecks changed transactions and uses indexed due times to mature pending gaps. Historical backfills recompute the full transaction for IDs touched on the requested UTC date.
4. Spark reads a bounded JDBC batch of new receipts and appends it to Delta on SeaweedFS’s local S3 endpoint. PostgreSQL reserves the batch before the write. Delta’s application ID and version make a repeated batch idempotent. [Delta idempotent writes](https://docs.delta.io/delta-batch/)
5. dbt checks ledger consistency and builds daily counts by currency and status. Prometheus, Alertmanager, and Grafana track outages and quality failures.

Amounts are integer minor units. The model supports one capture and one initial settlement per transaction, plus multiple refund operations. The default settlement grace period is one hour. Set `SETTLEMENT_GRACE_SECONDS` and backfill affected dates to apply a different grace rule to existing records.

The local stack runs a single Kafka broker, ledger database, archive writer, and Spark node. Throughput and failover at production scale require separate validation. Keep PostgreSQL, Kafka, and archive volumes together when restoring the demo.

## Verify

    python -m pip install -r requirements-dev.txt
    TEST_DATABASE_URL=postgresql://user:password@localhost:5432/payment python -m pytest -q
    git log --reverse --oneline

GitHub Actions runs pytest, Terraform validation, and the Compose smoke test on a fresh Kafka and PostgreSQL stack. The smoke test stops the consumer, publishes a late settlement, then starts the consumer and confirms recovery. The live-source smoke test also verifies broker acknowledgments, outbox catch-up, and reconciliation history.

The optional [Terraform configuration](infra/main.tf) provisions a private, versioned, encrypted AWS S3 bucket. Supply `aws_region` and `archive_bucket` when planning a deployment. Use its `delta_receipts_path` output with AWS credentials and leave `S3_ENDPOINT` unset for AWS. The local Compose setup requires no AWS account.

## Failure recovery, investigation, and benchmarks

Run the failure drill against an isolated Compose project. It verifies the committed ledger state before a SIGKILL, broker offset replay, duplicate suppression, out-of-order delivery, a refund delivered 24 hours after its event timestamp, a separate delayed refund settlement, and schema quarantine.

    scripts/failure-drill.sh /tmp/payment-recovery.json

Ask the investigator from the running dashboard container. It queries a read-only UTC snapshot and renders only verified facts. The default date is yesterday UTC. Set `GEMINI_API_KEY` for question-based selection or use `--offline` to print the evidence brief.

    docker compose exec dashboard python -m payment.investigate "Which pipeline needs to be rerun?" --date "$(date -u +%F)" --offline
    docker compose exec dashboard python -m payment.investigate "Which transactions caused the mismatch?"

Run the labelled evaluation offline. Add `--live` to evaluate Gemini against the synthetic questions using your API key.

    python -m payment.investigator_eval

Point the benchmark at a local PostgreSQL instance with schema-creation privileges. It creates and drops its own schema. Large runs require space for the seeded ledger, intermediate data, and WAL.

    BENCH_DATABASE_URL=postgresql://user:password@localhost:5432/payment python -m payment.benchmark --transactions 100000 --output /tmp/payment-benchmark.json

The published runs cover 100,000 and 1 million historical transactions. To exercise the 10-million target on an instance with enough storage, pass `--transactions 10000000 --duplicate-events 100000 --discrepancies 1000`. The 10-million run has no published measurement.

[Benchmark comparison](docs/engineering/processing-cost.md) · [1-million raw timings](reports/benchmark-million.json) · [Recovery evidence](reports/failure-drill.json) · [Offline investigator evaluation](reports/investigator-evaluation.json)

### Engineering articles

- [Why I chose Kafka over batch ingestion](docs/engineering/kafka-over-batch.md)
- [How I prevented duplicate financial calculations](docs/engineering/duplicate-calculations.md)
- [Why the net-total reconciliation algorithm failed](docs/engineering/net-total-failure.md)
- [How I handled late-arriving data](docs/engineering/late-arrivals.md)
- [How I reduced processing costs](docs/engineering/processing-cost.md)
- [Where the incident assistant can give incorrect answers](docs/engineering/ai-error-analysis.md)
