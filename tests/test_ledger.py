import json
import os
from contextlib import closing
from datetime import date
from uuid import uuid4

import psycopg2
import pytest
from psycopg2 import sql

from payment import store
from payment.demo import BASE, demo_events, sample_event


@pytest.fixture
def database(monkeypatch):
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL integration tests")
    monkeypatch.setenv("SETTLEMENT_GRACE_SECONDS", "3600")
    schema = sql.Identifier(f"test_{uuid4().hex}")
    with closing(psycopg2.connect(dsn)) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
            cur.execute(sql.SQL("SET search_path TO {}, public").format(schema))
        try:
            store.initialize(conn)
            yield conn
        finally:
            conn.rollback()
            with conn, conn.cursor() as cur:
                cur.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def feed(conn, events, start=0):
    return store.ingest(conn, [
        store.Receipt("test-events", 0, offset, json.dumps(event).encode())
        for offset, event in enumerate(events, start)
    ])


def query(conn, statement, params=()):
    with conn, conn.cursor() as cur:
        cur.execute(statement, params)
        return cur.fetchall() if cur.description else []


def status(conn, tx):
    return query(conn, "SELECT status, issues FROM reconciliation WHERE transaction_id = %s", (tx,))[0]


def test_demo_reconciliation_and_late_refund(database):
    events = demo_events("initial")
    results = feed(database, events)
    assert results.count("accepted") == 49
    assert results.count("duplicate") == 1
    assert results.count("quarantined") == 1
    assert status(database, "PAY-1004") == ("open", ["missing_settlement"])
    assert status(database, "PAY-1012") == ("open", ["settlement_amount_mismatch"])
    assert status(database, "PAY-1018") == ("open", ["refund_amount_mismatch"])
    assert status(database, "PAY-1024") == ("open", ["missing_refund_settlement"])
    assert query(database, "SELECT reason FROM receipts WHERE disposition = 'quarantined'") == [
        ("unsupported_schema_version",)
    ]
    assert feed(database, events) == ["replayed"] * len(events)
    assert feed(database, demo_events("late"), start=len(events)) == ["accepted"]
    assert status(database, "PAY-1024") == ("matched", [])
    counts_before = query(database, "SELECT status, count(*) FROM reconciliation GROUP BY status ORDER BY status")
    assert store.backfill_day(database, date(2025, 1, 15), batch_size=3) == 24
    assert store.backfill_day(database, date(2025, 1, 17)) == 1
    assert query(database, "SELECT status, count(*) FROM reconciliation GROUP BY status ORDER BY status") == counts_before
    assert query(database, "SELECT count(*) FROM receipts") == [(52,)]


def test_conflicts_and_malformed_records_are_isolated(database):
    original = sample_event("p-1", "capture", 1000)
    alias = {**original, "event_id": "retry"}
    assert feed(database, [
        original, alias, {**alias, "amount_minor": 900},
        {**original, "event_id": "other", "amount_minor": 800},
    ]) == ["accepted", "duplicate", "quarantined", "quarantined"]
    receipts = [
        store.Receipt("test-events", 0, 4, b"\xff"),
        store.Receipt("test-events", 0, 5, None),
    ]
    assert store.ingest(database, receipts) == ["quarantined", "quarantined"]
    assert query(database, "SELECT reason FROM receipts WHERE reason IS NOT NULL ORDER BY source_offset") == [
        ("event_id_conflict",), ("operation_conflict",), ("invalid_json",), ("unexpected_tombstone",),
    ]
    assert query(database, "SELECT amount_minor FROM ledger_events") == [(1000,)]


def test_transaction_rolls_back_and_retries(database, monkeypatch):
    original = store._reconcile

    def interrupt(_cur, _ids):
        raise RuntimeError("simulated crash before commit")

    monkeypatch.setattr(store, "_reconcile", interrupt)
    event = sample_event("p-2", "capture", 1000)
    with pytest.raises(RuntimeError, match="simulated crash"):
        feed(database, [event])
    assert query(database, "SELECT count(*) FROM receipts") == [(0,)]
    assert query(database, "SELECT count(*) FROM ledger_events") == [(0,)]
    monkeypatch.setattr(store, "_reconcile", original)
    assert feed(database, [event]) == ["accepted"]
    assert feed(database, [event]) == ["replayed"]


def test_grace_and_maturity(database):
    feed(database, [sample_event("p-3", "capture", 500)])
    query(database, "SELECT reconcile(ARRAY['p-3'], %s, interval '1 hour')", (BASE,))
    assert status(database, "p-3") == ("pending", [])
    assert store.refresh_due(database) == 1
    assert status(database, "p-3") == ("open", ["missing_settlement"])
    assert store.refresh_due(database) == 0


def test_pairs_cannot_hide_mismatches_that_cancel_in_net_total(database):
    feed(database, [
        sample_event("p-4", "capture", 1000),
        sample_event("p-4", "settlement", 900),
        sample_event("p-4", "refund", 400, operation="refund-4"),
        sample_event("p-4", "refund_settlement", 300, operation="refund-4", currency="EUR"),
    ])
    assert status(database, "p-4") == (
        "open", ["refund_currency_mismatch", "settlement_amount_mismatch"],
    )


def test_archive_retries_reserve_the_same_range(database):
    from payment.archive import reserve_batch

    path = "s3a://test/bronze"
    assert reserve_batch(database, path, 10)[1:] == (0, None)
    feed(database, [sample_event("p-1", "capture", 100)])
    first = reserve_batch(database, path, 10)
    assert first[1:] == (0, 1)
    feed(database, [sample_event("p-2", "capture", 200)], start=1)
    assert reserve_batch(database, path, 10) == first
    query(database, "UPDATE archive_progress SET exported_through = pending_through, pending_through = NULL")
    assert reserve_batch(database, path, 10) == (first[0], 1, 2)



def test_history_tracks_resolution_without_duplicate_transitions(database):
    capture = sample_event("p-audit", "capture", 500)
    settlement = sample_event("p-audit", "settlement", 500)
    feed(database, [capture])
    feed(database, [settlement], start=1)
    feed(database, [settlement], start=2)
    store.backfill_day(database, BASE.date())

    assert query(database, """SELECT from_status, to_status, issues FROM reconciliation_history
                              WHERE transaction_id = 'p-audit' ORDER BY change_id""") == [
        (None, "open", ["missing_settlement"]),
        ("open", "matched", []),
    ]


def test_source_outbox_recovers_rows_after_failed_publication(database):
    from pathlib import Path

    from payment.extractor import export_batch

    query(database, Path("source/outbox.sql").read_text())
    event = sample_event("live-payment", "capture", 500)
    query(database, """INSERT INTO payment_outbox (event_id, transaction_id, feed, payload)
                       VALUES (%s, %s, 'payments', %s::jsonb)""",
          (event["event_id"], event["transaction_id"], json.dumps(event)))

    class Publisher:
        def send_many(self, records):
            assert records[0][:2] == ("payments", "live-payment")
            self.payload = json.loads(records[0][2])

    class FailedPublisher:
        def send_many(self, _records):
            raise TimeoutError

    with pytest.raises(TimeoutError):
        export_batch(database, FailedPublisher())
    assert query(database, "SELECT published_at FROM payment_outbox") == [(None,)]
    publisher = Publisher()
    assert export_batch(database, publisher) == 1
    assert publisher.payload == event
    assert export_batch(database, publisher) == 0


def test_equal_net_total_hides_two_individual_mismatches(database):
    records = [
        sample_event("tx-net", "capture", 100),
        sample_event("tx-net", "settlement", 90),
        sample_event("tx-net", "refund", 20, operation="refund-net"),
        sample_event("tx-net", "refund_settlement", 10, operation="refund-net"),
    ]
    capture, settlement, refund, refund_settlement = (row["amount_minor"] for row in records)
    assert capture - refund == settlement - refund_settlement  # Net-only baseline misses both errors.
    feed(database, records)
    assert status(database, "tx-net") == ("open", ["refund_amount_mismatch", "settlement_amount_mismatch"])


def test_investigator_queries_only_requested_day_and_reports_observed_amounts(database):
    from datetime import timedelta
    from unittest.mock import patch

    from psycopg2.extras import Json

    from payment.investigate import collect

    day = BASE.date()
    event_time = BASE + timedelta(minutes=1)
    feed(database, [sample_event("tx-investigate", "capture", 5000),
                    sample_event("tx-investigate", "settlement", 4900)])
    feed(database, [{**sample_event("tx-schema", "capture", 500), "schema_version": 9}], start=2)
    query(database, "UPDATE reconciliation_history SET checked_at=%s", (event_time,))
    query(database, "UPDATE receipts SET received_at=%s", (BASE,))
    query(database, """INSERT INTO pipeline_events(pipeline,event_type,occurred_at,details)
                     VALUES ('dbt','run_failed',%s,%s), ('archive','run_failed',%s,'{}')""",
          (event_time, Json({"quality_report": {"passed": 1, "total": 2, "failed_checks": [
              {"name": "test.bad_rows", "status": "fail"}]}}), BASE + timedelta(days=1)))

    schema = query(database, "SELECT current_schema()")[0][0]
    reader = psycopg2.connect(os.environ["TEST_DATABASE_URL"], options=f"-c search_path={schema},public")
    with patch("payment.investigate.connect", return_value=reader):
        claims = {claim.ref: claim.text for claim in collect(day)}
    assert "5000 minor units USD" in claims["tx-tx-investigate"]
    assert "4900 minor units USD" in claims["tx-tx-investigate"]
    assert any("test.bad_rows" in text for text in claims.values())
    assert any("unsupported_schema_version" in text for text in claims.values())
    assert "rerun-dbt" in claims and "rerun-archive" not in claims
    assert event_time.isoformat() in claims["sql-window"]
