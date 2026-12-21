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
                      r.receipt_id, r.topic, r.partition_id, r.source_offset, r.received_at, r.source_name
               FROM ledger_events e JOIN receipts r USING (receipt_id)
               WHERE transaction_id = %s ORDER BY e.occurred_at, r.receipt_id LIMIT %s""",
            (transaction_id, EVIDENCE_LIMIT + 1),
        )
        rows = cur.fetchall()
        cur.execute(
            """SELECT from_status, to_status, issues, checked_at
               FROM reconciliation_history WHERE transaction_id = %s
               ORDER BY change_id DESC LIMIT 20""",
            (transaction_id,),
        )
        history = cur.fetchall()
    return {
        "incident": dict(incident), "events": rows[:EVIDENCE_LIMIT],
        "truncated": len(rows) > EVIDENCE_LIMIT, "history": history,
    }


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


class GeminiSummaryError(ValueError):
    """Gemini returned unavailable or unsupported incident evidence."""


def ai_summary(snapshot: dict) -> dict:
    from google import genai
    from google.genai import errors, types
    from httpx import HTTPError

    model = os.getenv("GEMINI_MODEL", "gemini-3.8-flash")
    name = "get_incident_evidence"
    prompt = types.Content(role="user", parts=[
        types.Part(text="Summarize the selected payment reconciliation incident from its evidence."),
    ])
    tool = types.Tool(function_declarations=[types.FunctionDeclaration(
        name=name, description="Return the selected incident's ledger evidence.",
    )])
    schema = {
        "type": "object",
        "properties": {"summary": {"type": "string"},
                       "receipts": {"type": "array", "items": {"type": "integer"}}},
        "required": ["summary", "receipts"],
    }
    try:
        with genai.Client(api_key=os.environ["GEMINI_API_KEY"], http_options=types.HttpOptions(
            timeout=15_000, retry_options=types.HttpRetryOptions(attempts=1),
        )) as client:
            first = client.models.generate_content(
                model=model, contents=[prompt],
                config=types.GenerateContentConfig(
                    tools=[tool],
                    tool_config=types.ToolConfig(function_calling_config=types.FunctionCallingConfig(
                        mode="ANY", allowed_function_names=[name],
                    )),
                    automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
                ),
            )
            calls = first.function_calls or []
            if len(calls) != 1 or calls[0].name != name or calls[0].args:
                raise GeminiSummaryError("Expected one scoped evidence function call")
            candidate = first.candidates[0].content
            result_part = types.Part(function_response=types.FunctionResponse(
                name=name, id=calls[0].id, response=_gemini_evidence(snapshot),
            ))
            summary = client.models.generate_content(
                model=model, contents=[prompt, candidate, types.Content(role="tool", parts=[result_part])],
                config=types.GenerateContentConfig(
                    system_instruction=(
                        "Use only the tool evidence. Explain observed discrepancies concisely. "
                        "Distinguish observed amounts from absent records. Do not infer root causes. "
                        "Cite supplied receipt IDs. State when evidence is truncated."
                    ),
                    tools=[tool],
                    tool_config=types.ToolConfig(function_calling_config=types.FunctionCallingConfig(mode="NONE")),
                    response_mime_type="application/json", response_json_schema=schema,
                ),
            )
            result = json.loads(summary.text or "")
    except (errors.APIError, HTTPError, OSError, KeyError, TypeError, IndexError, json.JSONDecodeError) as exc:
        raise GeminiSummaryError("Gemini could not summarize the incident") from exc

    allowed = {row["receipt_id"] for row in snapshot["events"]}
    refs = result.get("receipts") if isinstance(result, dict) else None
    text = result.get("summary") if isinstance(result, dict) else None
    if (not isinstance(text, str) or not text.strip() or not isinstance(refs, list) or not refs
            or any(type(ref) is not int or ref not in allowed for ref in refs)):
        raise GeminiSummaryError("Summary lacked valid receipt references")
    return {"summary": text.strip(), "receipts": list(dict.fromkeys(refs)), "source": "Gemini"}


def _gemini_evidence(snapshot: dict) -> dict:
    incident = snapshot["incident"]
    operations = {}
    events = []
    for row in snapshot["events"]:
        operation = (row["kind"].startswith("refund"), row["operation_id"])
        number = operations.setdefault(operation, len(operations) + 1)
        events.append({
            "operation": number, "kind": row["kind"], "receipt_id": row["receipt_id"],
            "amount_minor": row["amount_minor"], "currency": row["currency"],
            "occurred_at": row["occurred_at"].isoformat(),
        })
    return {
        "status": incident["status"], "issues": incident["issues"],
        "checked_at": incident["checked_at"].isoformat(), "events": events,
        "truncated": snapshot["truncated"],
    }
