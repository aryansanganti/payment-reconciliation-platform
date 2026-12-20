"""Read incident evidence and optionally summarize it with a single scoped tool."""

import json
import os
from contextlib import closing

from psycopg2.extras import RealDictCursor

from payment.store import connect

ISSUES = {
    "missing_capture": "Missing capture",
    "missing_settlement": "Missing settlement",
    "settlement_amount_mismatch": "Settlement amount mismatch",
    "settlement_currency_mismatch": "Settlement currency mismatch",
    "missing_refund_settlement": "Missing refund settlement",
    "orphan_refund_settlement": "Refund settlement without refund",
    "refund_amount_mismatch": "Refund amount mismatch",
    "refund_currency_mismatch": "Refund currency mismatch",
    "refund_without_capture": "Refund without capture",
    "refund_exceeds_capture": "Refund exceeds capture",
    "refund_capture_currency_mismatch": "Refund currency differs from capture",
}

QUEUE_LIMIT = 200
EVIDENCE_LIMIT = 100


def _read_queries():
    conn = connect()
    conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
    return conn


def overview(status: str, search: str):
    with closing(_read_queries()) as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT status, count(*) FROM reconciliation GROUP BY status")
        counts = {row["status"]: row["count"] for row in cur}
        cur.execute(
            """SELECT reason, count(*) AS records, max(received_at) AS latest
               FROM receipts WHERE disposition = 'quarantined' AND received_at >= now() - interval '1 hour'
               GROUP BY reason ORDER BY records DESC, reason""",
        )
        quarantine = cur.fetchall()
        clauses, params = [], []
        if status != "all":
            clauses.append("status = %s")
            params.append(status)
        if search:
            clauses.append("position(lower(%s) in lower(r.transaction_id)) > 0")
            params.append(search)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        cur.execute(
            """SELECT r.transaction_id, r.status, r.issues, r.currency, r.captured_minor,
                      r.settled_minor, e.currency AS settled_currency
               FROM reconciliation r LEFT JOIN ledger_events e
                 ON e.kind = 'settlement' AND e.operation_id = r.transaction_id"""
            + where + " ORDER BY r.checked_at DESC, r.transaction_id LIMIT %s",
            (*params, QUEUE_LIMIT + 1),
        )
        rows = cur.fetchall()
        cur.execute("SELECT check_name, ok, checked_at FROM pipeline_health ORDER BY check_name")
        return counts, quarantine, rows, {row["check_name"]: row for row in cur}


def evidence(transaction_id: str):
    with closing(_read_queries()) as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT * FROM reconciliation WHERE transaction_id = %s", (transaction_id,))
        incident = cur.fetchone()
        if incident is None:
            return None
        cur.execute(
            """SELECT e.event_id, e.operation_id, e.kind, e.amount_minor, e.currency, e.occurred_at,
                      r.receipt_id, r.topic, r.partition_id, r.source_offset, r.received_at
               FROM ledger_events e JOIN receipts r USING (receipt_id)
               WHERE transaction_id = %s ORDER BY e.occurred_at, r.receipt_id LIMIT %s""",
            (transaction_id, EVIDENCE_LIMIT + 1),
        )
        rows = cur.fetchall()
    return {"incident": dict(incident), "events": rows[:EVIDENCE_LIMIT], "truncated": len(rows) > EVIDENCE_LIMIT}


def factual_summary(snapshot: dict) -> dict:
    incident = snapshot["incident"]
    status = incident["status"]
    if status == "open":
        findings = ", ".join(ISSUES[issue].lower() for issue in incident["issues"])
        text = f"{incident['transaction_id']} has open exceptions: {findings}."
    elif status == "pending":
        text = f"{incident['transaction_id']} is waiting for its counterpart within the settlement window."
    else:
        text = f"{incident['transaction_id']} is matched against its payment and settlement records."
    return {"summary": text, "receipts": [row["receipt_id"] for row in snapshot["events"]], "source": "Ledger rules"}


def ai_summary(snapshot: dict) -> dict:
    from openai import OpenAI

    client = OpenAI(timeout=15, max_retries=0)
    model = os.getenv("OPENAI_MODEL", "gpt-4.1-mini")
    selected = snapshot["incident"]["transaction_id"]
    tool = {
        "type": "function",
        "name": "get_incident_evidence",
        "description": "Return the evidence snapshot for the selected transaction.",
        "strict": True,
        "parameters": {"type": "object", "properties": {}, "required": [], "additionalProperties": False},
    }
    messages = [{"role": "user", "content": f"Summarize the reconciliation incident for {selected}."}]
    first = client.responses.create(
        model=model, input=messages, tools=[tool],
        tool_choice={"type": "function", "name": tool["name"]},
        parallel_tool_calls=False, store=False,
    )
    calls = [item for item in first.output if item.type == "function_call" and item.name == tool["name"]]
    if len(calls) != 1 or json.loads(calls[0].arguments) != {}:
        raise ValueError("Expected one incident evidence tool call")
    allowed = {row["receipt_id"] for row in snapshot["events"]}
    narrative = client.responses.create(
        model=model, store=False,
        instructions=(
            "Use only the tool evidence. Explain each observed discrepancy concisely. "
            "Distinguish observed amounts from absent records. Do not infer root causes. "
            "Cite receipt IDs present in the evidence. State when evidence is truncated."
        ),
        input=[*messages, *first.output, {
            "type": "function_call_output", "call_id": calls[0].call_id,
            "output": json.dumps(snapshot, default=str),
        }],
        text={"format": {
            "type": "json_schema", "name": "incident_summary", "strict": True,
            "schema": {"type": "object", "additionalProperties": False,
                       "properties": {"summary": {"type": "string"},
                                      "receipts": {"type": "array", "items": {"type": "integer"}}},
                       "required": ["summary", "receipts"]},
        }},
    )
    result = json.loads(narrative.output_text)
    if not result["summary"].strip() or not result["receipts"] or not set(result["receipts"]) <= allowed:
        raise ValueError("Summary lacked valid receipt references")
    return {**result, "source": "AI summary"}
