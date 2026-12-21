"""Compare full and incremental reconciliation in a disposable PostgreSQL schema."""

import argparse
import json
import os
import platform
from contextlib import closing, contextmanager
from datetime import timedelta
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from payment.demo import BASE, sample_event
from payment.store import Receipt, _record, ingest, initialize

CHECK_TIME = BASE + timedelta(days=3)
GRACE = timedelta(hours=1)
CHUNK = 10_000


@contextmanager
def isolated(dsn):
    schema = sql.Identifier(f"bench_{uuid4().hex}")
    with closing(psycopg2.connect(dsn, options="-c timezone=UTC")) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
            cur.execute(sql.SQL("SET search_path TO {}").format(schema))
        try:
            initialize(conn)
            yield conn
        finally:
            conn.rollback()
            with conn, conn.cursor() as cur:
                cur.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def reconcile_range(cur, count):
    for lower in range(1, count + 1, CHUNK):
        cur.execute(
            """SELECT reconcile(ARRAY(SELECT 'B' || n FROM generate_series(%s, %s) n), %s, %s)""",
            (lower, min(count, lower + CHUNK - 1), CHECK_TIME, GRACE),
        )


def seed(conn, count, discrepancies):
    # Seed the already-validated historical ledger in bulk. This stage is outside
    # the reconciliation timer and does not stand in for Kafka ingestion throughput.
    with conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO receipts(topic, partition_id, source_offset, event_id, disposition)
               SELECT 'benchmark-history', 0, 2 * n + k, CASE k WHEN 0 THEN 'bc-' ELSE 'bs-' END || n,
                      'accepted'
               FROM generate_series(1, %s) n CROSS JOIN generate_series(0, 1) k""",
            (count,),
        )
        cur.execute(
            """INSERT INTO ledger_events
                   (event_id, transaction_id, operation_id, kind, amount_minor, currency, occurred_at, receipt_id)
               SELECT event_id, 'B' || (source_offset / 2), 'B' || (source_offset / 2),
                      CASE source_offset %% 2 WHEN 0 THEN 'capture' ELSE 'settlement' END,
                      10000 + (source_offset / 2 %% 100)
                          - (source_offset %% 2 = 1 AND source_offset / 2 <= %s)::int,
                      'USD', %s, receipt_id
               FROM receipts WHERE topic = 'benchmark-history'""",
            (discrepancies, BASE),
        )
        reconcile_range(cur, count)


def score(cur, count, discrepancies, changed):
    cur.execute(
        """SELECT count(*) FILTER (WHERE status = 'open' AND substring(transaction_id, 2)::bigint <= %s
                      AND issues = ARRAY['settlement_amount_mismatch']),
                  count(*) FILTER (WHERE status = 'open'),
                  count(*) FILTER (WHERE refunds = 1 AND transaction_id = ANY(%s)),
                  count(*) FILTER (WHERE status = 'pending'),
                  count(*)
           FROM reconciliation""",
        (discrepancies, changed),
    )
    total_correct, open_count, refunds, pending, total = cur.fetchone()
    if (total_correct, open_count, refunds, pending, total) != (discrepancies, discrepancies, len(changed), 0, count):
        raise RuntimeError("Reconciliation differs from the labelled reference")
    return {"true_positives": total_correct, "false_positives": open_count - total_correct,
            "false_negatives": discrepancies - total_correct}


def stage_refunds(conn, count, changed_count):
    changed = [f"B{n}" for n in range(count - changed_count + 1, count + 1)]
    with conn, conn.cursor() as cur:
        for index, tx in enumerate(changed):
            refund = sample_event(tx, "refund", 240, operation=f"br-{tx}", at=BASE)
            settlement = sample_event(tx, "refund_settlement", 240, operation=f"br-{tx}", at=BASE + timedelta(days=1))
            for offset, event in enumerate((refund, settlement), start=index * 2):
                _record(cur, Receipt("benchmark-late", 0, offset, json.dumps(event).encode()), set())
    return changed


def compare(conn, count, discrepancies, changed, repetitions):
    timings = {"full": [], "incremental": []}
    checked = CHECK_TIME + timedelta(seconds=1)
    with conn, conn.cursor() as cur:
        for trial in range(repetitions):
            for mode in (("full", "incremental") if trial % 2 == 0 else ("incremental", "full")):
                cur.execute("SAVEPOINT benchmark_trial")
                started = perf_counter()
                if mode == "full":
                    for lower in range(1, count + 1, CHUNK):
                        cur.execute(
                            """SELECT reconcile(ARRAY(SELECT 'B'||n FROM generate_series(%s,%s) n),%s,%s)""",
                            (lower, min(count, lower + CHUNK - 1), checked, GRACE),
                        )
                else:
                    cur.execute("SELECT reconcile(%s,%s,%s)", (changed, checked, GRACE))
                timings[mode].append(round(perf_counter() - started, 6))
                metrics = score(cur, count, discrepancies, changed)
                cur.execute("SELECT count(*) FROM reconciliation WHERE checked_at=%s", (checked,))
                if cur.fetchone()[0] != (count if mode == "full" else len(changed)):
                    raise RuntimeError("Unexpected recomputation scope")
                cur.execute("ROLLBACK TO SAVEPOINT benchmark_trial")
                cur.execute("RELEASE SAVEPOINT benchmark_trial")
    medians = {key: median(value) for key, value in timings.items()}
    return timings, medians, metrics


def replay(conn, count, duplicates):
    def monetary_snapshot():
        with conn, conn.cursor() as cur:
            cur.execute("SELECT currency,kind,count(*),sum(amount_minor) FROM ledger_events GROUP BY 1,2 ORDER BY 1,2")
            return cur.fetchall()

    before = monetary_snapshot()
    accepted_during_replay = 0
    for lower in range(0, duplicates, 1000):
        rows = []
        for offset in range(lower, min(duplicates, lower + 1000)):
            n = offset % count + 1
            event = sample_event(f"B{n}", "capture", 10000 + n % 100, event_id=f"bc-{n}")
            rows.append(Receipt("benchmark-replayed-capture", 0, offset, json.dumps(event).encode()))
        first_pass = ingest(conn, rows)
        second_pass = ingest(conn, rows)
        accepted_during_replay += first_pass.count("accepted") + second_pass.count("accepted")
        if first_pass != ["duplicate"] * len(rows) or second_pass != ["replayed"] * len(rows):
            raise RuntimeError("Duplicate or offset replay classification failed")
    if monetary_snapshot() != before or accepted_during_replay:
        raise RuntimeError("Replay affected the financial ledger")
    return accepted_during_replay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--transactions", type=int, default=100_000)
    parser.add_argument("--duplicate-events", type=int, default=100_000)
    parser.add_argument("--discrepancies", type=int, default=1000)
    parser.add_argument("--changed", type=int, default=50)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if (not 0 < args.discrepancies <= args.transactions or not 0 < args.changed <= args.transactions
            or args.duplicate_events < 0 or args.trials < 1):
        parser.error("Use positive transactions, discrepancies, changed IDs and trials, with nonnegative duplicates.")
    with isolated(os.environ["BENCH_DATABASE_URL"]) as conn:
        start = perf_counter()
        seed(conn, args.transactions, args.discrepancies)
        load_seconds = round(perf_counter() - start, 3)
        changed = stage_refunds(conn, args.transactions, args.changed)
        samples, medians, detection = compare(conn, args.transactions, args.discrepancies, changed, args.trials)
        start = perf_counter()
        duplicate_effects = replay(conn, args.transactions, args.duplicate_events)
        replay_seconds = round(perf_counter() - start, 3)
        report = {
            "host": platform.platform(), "postgresql": conn.server_version,
            "simulated_transactions": args.transactions, "duplicate_events": args.duplicate_events,
            "replayed_broker_positions": args.duplicate_events, "injected_discrepancies": args.discrepancies,
            "changed_transactions": args.changed, "trials": args.trials,
            "transactions_recomputed": {"full": args.transactions, "incremental": args.changed},
            "duration_seconds": samples, "median_seconds": medians,
            "incremental_improvement_percent": round(100 * (1 - medians["incremental"] / medians["full"]), 2),
            "duplicate_monetary_effects": duplicate_effects, **detection,
            "detection_rate_percent": 100 * detection["true_positives"] / args.discrepancies,
            "historical_seed_seconds": load_seconds, "duplicate_and_replay_seconds": replay_seconds,
        }
    text = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(text)
    print(text, end="")


if __name__ == "__main__":
    main()
