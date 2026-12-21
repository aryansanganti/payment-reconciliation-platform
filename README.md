# Payment Reconciliation

A local data engineering project that matches payment and settlement events, isolates invalid records, and exposes the receipts behind each exception.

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

Set `ALERT_WEBHOOK_URL` in `.env` to deliver Alertmanager JSON to a team receiver. With the default configuration, Docker logs show alert delivery. Set `GEMINI_API_KEY` to enable the dashboard’s **Generate Gemini summary** action. The action gives its tool only the selected transaction’s evidence and validates cited receipt IDs. Ledger summaries work offline.

## How the pipeline works

1. Kafka events use transaction ID keys. PostgreSQL records each broker position once and deduplicates canonical records by envelope ID and business operation.
2. The worker commits Kafka offsets after the ledger transaction commits. Replayed broker positions are safe to consume again. Invalid records retain their raw receipts and quarantine reason.
3. SQL compares each capture and refund to its matching settlement operation. It rechecks changed transactions and uses indexed due times to mature pending gaps. Historical backfills recompute the full transaction for IDs touched on the requested UTC date.
4. Spark reads a bounded JDBC batch of new receipts and appends it to Delta on SeaweedFS’s local S3 endpoint. PostgreSQL reserves the batch before the write. Delta’s application ID and version make a repeated batch idempotent. [Delta idempotent writes](https://docs.delta.io/delta-batch/)
5. dbt checks ledger consistency and builds daily counts by currency and status. Prometheus, Alertmanager, and Grafana track outages and quality failures.

Amounts are integer minor units. The model supports one capture and one initial settlement per transaction, plus multiple refund operations. The default settlement grace period is one hour. Set `SETTLEMENT_GRACE_SECONDS` and backfill affected dates to apply a different grace rule to existing records.

The demo runs a single broker, database, archive writer, and Spark node. Throughput and failover at production scale require separate validation. Keep PostgreSQL, Kafka, and archive volumes together when restoring the demo.

## Verify

    python -m pip install -r requirements-dev.txt
    TEST_DATABASE_URL=postgresql://user:password@localhost:5432/payment python -m pytest -q
    git log --reverse --oneline

GitHub Actions runs pytest, Terraform validation, and the Compose smoke test on a fresh Kafka and PostgreSQL stack. The smoke test stops the consumer, publishes a late settlement, then starts the consumer and confirms recovery.

The optional [Terraform configuration](infra/main.tf) provisions a private, versioned, encrypted AWS S3 bucket. Supply `aws_region` and `archive_bucket` when planning a deployment. Use its `delta_receipts_path` output with AWS credentials and leave `S3_ENDPOINT` unset for AWS. The local Compose setup requires no AWS account.
