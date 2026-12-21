"""Write broker receipts and canonical events in one PostgreSQL transaction."""

import os
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import psycopg2

from payment.events import Event, InvalidEvent

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Receipt:
    topic: str
    partition: int
    offset: int
    payload: bytes | None
    source: str | None = None


def connect():
    return psycopg2.connect(
        os.getenv("DATABASE_URL", "postgresql://payment:payment@localhost:5432/payment"),
        connect_timeout=5,
        options="-c timezone=UTC",
    )


def initialize(conn):
    with conn, conn.cursor() as cur:
        for path in sorted((ROOT / "db").glob("*.sql")):
            cur.execute(path.read_text())


def ingest(conn, receipts: list[Receipt]) -> list[str]:
    if not receipts:
        return []
    with conn, conn.cursor() as cur:
        # Serialize the short write batch so receipt IDs become visible in order.
        # The archive can then checkpoint its largest exported ID without gaps.
        _lock_writer(cur)
        changed = set()
        dispositions = [_record(cur, receipt, changed) for receipt in receipts]
        _reconcile(cur, sorted(changed))
        return dispositions


def _lock_writer(cur):
    cur.execute("SELECT pg_advisory_xact_lock(90101)")


def _reconcile(cur, transaction_ids: list[str]):
    grace = timedelta(seconds=int(os.getenv("SETTLEMENT_GRACE_SECONDS", "3600")))
    if grace < timedelta():
        raise ValueError("SETTLEMENT_GRACE_SECONDS must be nonnegative")
    if transaction_ids:
        cur.execute("SELECT reconcile(%s, clock_timestamp(), %s)", (transaction_ids, grace))


def refresh_due(conn, limit: int = 1000) -> int:
    with conn, conn.cursor() as cur:
        _lock_writer(cur)
        cur.execute(
            """SELECT transaction_id FROM reconciliation WHERE next_check_at <= clock_timestamp()
               ORDER BY next_check_at, transaction_id LIMIT %s""",
            (limit,),
        )
        ids = [row[0] for row in cur]
        _reconcile(cur, ids)
        return len(ids)


def backfill_day(conn, day: date, batch_size: int = 1000) -> int:
    since = datetime.combine(day, time.min, tzinfo=timezone.utc)
    after_id = ""
    total = 0
    while True:
        with conn, conn.cursor() as cur:
            _lock_writer(cur)
            cur.execute(
                """SELECT DISTINCT transaction_id FROM ledger_events
                   WHERE occurred_at >= %s AND occurred_at < %s AND transaction_id > %s
                   ORDER BY transaction_id LIMIT %s""",
                (since, since + timedelta(days=1), after_id, batch_size),
            )
            ids = [row[0] for row in cur]
            _reconcile(cur, ids)
        if not ids:
            return total
        total += len(ids)
        after_id = ids[-1]


def _record(cur, receipt: Receipt, changed: set[str]) -> str:
    coordinates = (receipt.topic, receipt.partition, receipt.offset)
    cur.execute(
        "SELECT 1 FROM receipts WHERE (topic, partition_id, source_offset) = (%s, %s, %s)",
        coordinates,
    )
    if cur.fetchone():
        return "replayed"

    event = None
    canonical_id = None
    reason = None
    try:
        if receipt.payload is None:
            raise InvalidEvent("unexpected_tombstone")
        event = Event.parse(receipt.payload)
    except InvalidEvent as exc:
        disposition, reason = "quarantined", str(exc)
    else:
        disposition, reason, canonical_id = _classify(cur, event)

    cur.execute(
        """
        INSERT INTO receipts (topic, partition_id, source_offset, raw_payload, event_id, disposition, reason, source_name)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING receipt_id
        """,
        (*coordinates, receipt.payload, event.event_id if event else None, disposition, reason, receipt.source),
    )
    receipt_id = cur.fetchone()[0]
    if disposition == "accepted":
        cur.execute(
            """
            INSERT INTO ledger_events (event_id, transaction_id, operation_id, kind,
                                       amount_minor, currency, occurred_at, receipt_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (event.event_id, *event.business_payload(), receipt_id),
        )
        canonical_id = event.event_id
        changed.add(event.transaction_id)
    if canonical_id:
        cur.execute(
            "INSERT INTO event_ids VALUES (%s, %s) ON CONFLICT (event_id) DO NOTHING",
            (event.event_id, canonical_id),
        )
    return disposition


def _classify(cur, event: Event) -> tuple[str, str | None, str | None]:
    fields = """e.event_id, e.transaction_id, e.operation_id, e.kind,
                e.amount_minor, e.currency, e.occurred_at"""
    cur.execute(
        f"""SELECT {fields} FROM event_ids i
            JOIN ledger_events e ON i.canonical_event_id = e.event_id WHERE i.event_id = %s""",
        (event.event_id,),
    )
    existing = cur.fetchone()
    if existing:
        if existing[1:] == event.business_payload():
            return "duplicate", None, existing[0]
        return "quarantined", "event_id_conflict", None

    cur.execute(
        f"SELECT {fields} FROM ledger_events e WHERE (kind, operation_id) = (%s, %s)",
        (event.kind, event.operation_id),
    )
    existing = cur.fetchone()
    if existing:
        if existing[1:] == event.business_payload():
            return "duplicate", None, existing[0]
        return "quarantined", "operation_conflict", None
    return "accepted", None, None
