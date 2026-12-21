"""Answer reconciliation questions by selecting verifiable, read-only evidence."""

import argparse
import json
import os
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

from psycopg2.extras import RealDictCursor

from payment.incidents import ISSUES
from payment.store import connect

RERUN_TARGETS = {"dbt": "audit_ledger", "archive": "archive_receipts"}


@dataclass(frozen=True)
class Claim:
    ref: str
    text: str


def collect(day: date) -> list[Claim]:
    start = datetime.combine(day, time.min, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    conn = connect()
    conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
    with closing(conn), conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SET LOCAL statement_timeout = '5s'")
        window = (start, end)
        cur.execute(
            """SELECT count(DISTINCT transaction_id) AS affected, min(checked_at) AS first_check
               FROM reconciliation_history WHERE to_status = 'open' AND checked_at >= %s AND checked_at < %s""",
            window,
        )
        aggregate = cur.fetchone()
        cur.execute(
            """WITH first_open AS (
                   SELECT DISTINCT ON (transaction_id) transaction_id, checked_at, issues
                   FROM reconciliation_history WHERE to_status = 'open' AND checked_at >= %s AND checked_at < %s
                   ORDER BY transaction_id, checked_at, change_id
               ), selected AS (
                   SELECT * FROM first_open ORDER BY checked_at, transaction_id LIMIT 50
               )
               SELECT s.*, e.kind, e.amount_minor, e.currency, e.receipt_id
               FROM selected s LEFT JOIN LATERAL (
                   SELECT l.kind, l.amount_minor, l.currency, l.receipt_id
                   FROM ledger_events l JOIN receipts r USING (receipt_id)
                   WHERE l.transaction_id = s.transaction_id AND r.received_at <= s.checked_at
                   ORDER BY l.kind, l.receipt_id LIMIT 12
               ) e ON true ORDER BY s.checked_at, s.transaction_id, e.kind, e.receipt_id""",
            window,
        )
        exceptions = cur.fetchall()
        cur.execute(
            """SELECT id, pipeline, event_type, occurred_at, details
               FROM pipeline_events WHERE occurred_at >= %s AND occurred_at < %s
               ORDER BY occurred_at, id LIMIT 60""",
            window,
        )
        logs = cur.fetchall()
        cur.execute(
            """SELECT reason, count(*) AS records, min(receipt_id) AS example_receipt
               FROM receipts WHERE disposition='quarantined' AND received_at >= %s AND received_at < %s
               GROUP BY reason ORDER BY records DESC, reason LIMIT 20""",
            window,
        )
        quarantined = cur.fetchall()
        cur.execute(
            """SELECT DISTINCT ON (pipeline) id, pipeline, event_type, occurred_at
               FROM pipeline_events WHERE pipeline IN ('dbt', 'archive')
                   AND event_type IN ('run_succeeded', 'run_failed') AND occurred_at >= %s
               ORDER BY pipeline, occurred_at DESC, id DESC""", (start,),
        )
        latest_runs = cur.fetchall()
        cur.execute(
            """SELECT count(*) AS destinations, count(pending_through) AS pending
               FROM archive_progress""",
        )
        checkpoints = cur.fetchone()

    first = aggregate["first_check"]
    if first:
        window_text = (f"Open exception transitions on {day} UTC affected {aggregate['affected']} transactions. "
                       f"The earliest recorded open exception in the window was {first.astimezone(timezone.utc).isoformat()}.")
    else:
        window_text = f"No open exception transitions were recorded on {day} UTC."
    claims = [Claim("sql-window", window_text)]
    by_transaction = {}
    for row in exceptions:
        by_transaction.setdefault(row["transaction_id"], []).append(row)
    if aggregate["affected"] > len(by_transaction):
        claims.append(Claim("sql-limit", f"Transaction evidence lists the first {len(by_transaction)} exceptions."))
    for tx, rows in by_transaction.items():
        row = rows[0]
        findings = ", ".join(ISSUES[code].lower() for code in row["issues"])
        amounts = ", ".join(
            f"{line['kind']} {line['amount_minor']} minor units {line['currency']} (receipt {line['receipt_id']})"
            for line in rows if line["receipt_id"] is not None
        )
        evidence_text = f" Receipts observed by then, up to 12 for this transaction: {amounts}." if amounts else ""
        claims.append(Claim(f"tx-{tx}", f"{tx} opened at {row['checked_at'].astimezone(timezone.utc).isoformat()} with {findings}.{evidence_text}"))
    for log in logs:
        details = log["details"]
        context = ""
        if log["event_type"] == "offset_replay":
            context = f" {details['receipts']} previously committed receipts replayed."
        if log["event_type"] == "fault_drill_kill":
            context = " The failure drill killed the consumer after ledger commit and before Kafka offset commit."
        if log["event_type"] == "run_failed":
            context = f" The run started at {details.get('started_at', 'an unrecorded time')}."
        claims.append(Claim(f"log-{log['id']}",
                            f"{log['pipeline']} logged {log['event_type']} at {log['occurred_at'].astimezone(timezone.utc).isoformat()}.{context}"))
        report = details.get("quality_report")
        if report is not None:
            failed = ", ".join(f"{check['name']} ({check['status']})" for check in report["failed_checks"])
            text = f"dbt reported {report['passed']} passing results out of {report['total']}."
            if failed:
                text += f" Reported unsuccessful or warning checks, up to 20: {failed}."
            claims.append(Claim(f"quality-{log['id']}", text))
    for row in quarantined:
        example = row["example_receipt"]
        claims.append(Claim(
            f"quarantine-{example}",
            f"Quarantine recorded {row['records']} receipts with reason {row['reason']} "
            f"in the UTC window (example receipt {example}).",
        ))
    failed = [row for row in latest_runs if row["event_type"] == "run_failed"
              and start <= row["occurred_at"] < end]
    for row in failed:
        task = RERUN_TARGETS[row["pipeline"]]
        claims.append(Claim(f"rerun-{row['pipeline']}",
                            f"Review and rerun Airflow task {task} in payment_reliability. "
                            f"Its latest recorded run since the investigation window began failed (log {row['id']})."))
    if not failed:
        claims.append(Claim("rerun-none", "No failed task from the requested window remains the latest recorded dbt or archive outcome."))
    claims.append(Claim("archive-metadata", f"Current archive metadata has {checkpoints['pending']} pending batches "
                                           f"across {checkpoints['destinations']} destinations."))
    return claims


def validate_selection(plan, claims: list[Claim]) -> list[Claim]:
    if not isinstance(plan, dict) or set(plan) != {"claims"}:
        raise ValueError("Expected a claims-only response")
    refs = plan["claims"]
    available = {claim.ref: claim for claim in claims}
    if (not isinstance(refs, list) or not 1 <= len(refs) <= 20
            or any(not isinstance(ref, str) or ref not in available for ref in refs)
            or len(set(refs)) != len(refs)):
        raise ValueError("Response references unsupported, duplicate or missing claims")
    return [available[ref] for ref in refs]


def gemini_plan(question: str, claims: list[Claim]):
    from google import genai
    from google.genai import types

    schema = {"type": "object", "properties": {"claims": {"type": "array", "items": {"type": "string"}}},
              "required": ["claims"]}
    model = os.getenv("GEMINI_MODEL", "gemini-3.8-flash")
    with genai.Client(api_key=os.environ["GEMINI_API_KEY"], http_options=types.HttpOptions(timeout=15_000)) as client:
        response = client.models.generate_content(
            model=model,
            contents=json.dumps({"question": question, "evidence": {claim.ref: claim.text for claim in claims}}),
            config=types.GenerateContentConfig(
                system_instruction="Select only evidence IDs that directly answer the question. Return up to 20 unique IDs. "
                                   "Do not write claims, calculate amounts, infer causes or invent IDs. Prefer the window "
                                   "summary when the evidence cannot answer more specifically.",
                response_mime_type="application/json", response_json_schema=schema,
            ),
        )
    return json.loads(response.text or "")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("question")
    parser.add_argument("--date", type=date.fromisoformat, default=datetime.now(timezone.utc).date() - timedelta(days=1))
    parser.add_argument("--offline", action="store_true", help="Print the deterministic evidence brief without Gemini")
    args = parser.parse_args()
    claims = collect(args.date)
    if args.offline:
        selected = claims
    else:
        if not os.getenv("GEMINI_API_KEY"):
            parser.error("Set GEMINI_API_KEY or pass --offline for the evidence brief.")
        from google.genai.errors import APIError
        from httpx import HTTPError
        try:
            selected = validate_selection(gemini_plan(args.question, claims), claims)
        except (APIError, HTTPError, ValueError) as exc:
            parser.exit(1, f"Gemini returned unavailable or invalid evidence. Use --offline. ({type(exc).__name__})\n")
    for claim in selected:
        print(f"[{claim.ref}] {claim.text}")


if __name__ == "__main__":
    main()
