"""Streamlit operations dashboard for payment reconciliation."""

import os
from datetime import datetime, timezone
from html import escape
from pathlib import Path

import psycopg2
import streamlit as st

from payment.incidents import ISSUES, QUEUE_LIMIT, GeminiSummaryError, ai_summary, evidence, factual_summary, overview

STATUS = {"open": "Open", "pending": "Pending", "matched": "Matched"}
KINDS = {
    "capture": "Capture", "settlement": "Settlement",
    "refund": "Refund", "refund_settlement": "Refund settlement",
}
PAGE_SIZE = 12
STYLES = Path(__file__).with_name("styles.css")


def stamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%d %b %Y, %H:%M")


def amount(value: int | None, currency: str | None) -> str:
    return f"{value:,} {currency}" if value is not None else "—"


def table(label, columns, rows):
    headers = "".join(f'<th scope="col" class="{style}">{escape(title)}</th>' for title, style in columns)
    body = "".join(
        "<tr>" + "".join(f'<td class="{style}">{cell}</td>' for (_, style), cell in zip(columns, row)) + "</tr>"
        for row in rows
    )
    st.html(
        f'<div class="ledger-scroll" tabindex="0" role="region" aria-label="{escape(label)}">'
        f'<table class="ledger-table" aria-label="{escape(label)}">'
        f"<thead><tr>{headers}</tr></thead><tbody>{body}</tbody></table></div>"
    )


def stats(counts, quarantined):
    items = [
        ("Open exceptions", counts.get("open", 0)),
        ("Awaiting settlement", counts.get("pending", 0)),
        ("Matched", counts.get("matched", 0)),
        ("Quarantined · last hour", sum(row["records"] for row in quarantined)),
    ]
    st.html(
        '<dl class="summary-strip" aria-label="Reconciliation totals">'
        + "".join(f"<div><dt>{label}</dt><dd>{count:,}</dd></div>" for label, count in items)
        + "</dl>"
    )


def queue(rows):
    if not rows:
        st.info("No transactions match these filters.")
        return
    page_count = (min(len(rows), QUEUE_LIMIT) - 1) // PAGE_SIZE + 1
    page = st.number_input("Page", min_value=1, max_value=page_count, step=1) if page_count > 1 else 1
    start = (page - 1) * PAGE_SIZE
    visible = rows[:QUEUE_LIMIT][start:start + PAGE_SIZE]
    table("Reconciliation transactions", [
        ("Transaction", "id"), ("Status", ""), ("Finding", "finding"),
        ("Captured", "number"), ("Settled", "number"),
    ], [
        [
            escape(row["transaction_id"]),
            f'<span class="pill {row["status"]}">{STATUS[row["status"]]}</span>',
            escape(", ".join(ISSUES[issue] for issue in row["issues"]) or "—"),
            escape(amount(row["captured_minor"], row["currency"])),
            escape(amount(row["settled_minor"], row["settled_currency"])),
        ]
        for row in visible
    ])
    st.caption("Amounts in minor units. Showing the 200 newest matches." if len(rows) > QUEUE_LIMIT
               else "Amounts in minor units.")
    st.subheader("Receipt evidence")
    selected = st.selectbox(
        "Transaction to review", [row["transaction_id"] for row in visible],
        index=None, placeholder="Select a transaction",
    )
    if selected:
        review(selected)


def review(transaction_id):
    snapshot = evidence(transaction_id)
    if snapshot is None:
        st.info("This transaction is no longer available.")
        return
    incident = snapshot["incident"]
    key = (transaction_id, incident["checked_at"].isoformat())
    summary = factual_summary(snapshot)
    st.html(f'<p class="finding-summary">{escape(summary["summary"])}</p>')
    st.caption(f"Last checked {stamp(incident['checked_at'])} UTC.")
    if incident["next_check_at"]:
        st.caption(f"Next settlement check {stamp(incident['next_check_at'])} UTC.")

    if os.getenv("GEMINI_API_KEY"):
        if st.button("Generate Gemini summary"):
            try:
                with st.spinner("Reviewing receipt evidence…"):
                    st.session_state["generated_summary"] = (key, ai_summary(snapshot))
            except GeminiSummaryError:
                st.warning("Gemini summary unavailable. Ledger findings and receipts are shown below.")
        previous = st.session_state.get("generated_summary")
        if previous and previous[0] == key:
            st.html(f'<p class="finding-summary">{escape(previous[1]["summary"])}</p>')
            ids = ", ".join(str(ref) for ref in previous[1]["receipts"])
            st.caption(f"Gemini summary cites receipts {ids}.")
    if snapshot["truncated"]:
        st.caption("Showing the first 100 canonical events.")
    table("Canonical receipts", [
        ("Receipt", "id"), ("Event", ""), ("Amount", "number"), ("Occurred · UTC", ""),
        ("Feed", ""), ("Kafka location", "id"),
    ], [
        [
            str(event["receipt_id"]),
            escape(f'{KINDS[event["kind"]]} · {event["operation_id"]}'),
            escape(amount(event["amount_minor"], event["currency"])),
            stamp(event["occurred_at"]),
            escape(event["source_name"] or "—"),
            escape(f'{event["topic"]} / {event["partition_id"]} / {event["source_offset"]}'),
        ]
        for event in snapshot["events"]
    ])


    with st.expander("Reconciliation history"):
        st.caption("Last 20 recorded changes.")
        table("Reconciliation history", [
            ("Checked · UTC", ""), ("Previous status", ""), ("Status", ""), ("Findings", "finding"),
        ], [
            [stamp(change["checked_at"]), STATUS.get(change["from_status"], "—"), STATUS[change["to_status"]],
             escape(", ".join(ISSUES[issue] for issue in change["issues"]) or "—")]
            for change in snapshot["history"]
        ])


def quality(quarantined, health):
    st.subheader("Pipeline checks")
    now = datetime.now(timezone.utc)
    for name, label, max_age in [("consumer", "Kafka consumer", 90), ("dbt", "dbt checks", 900)]:
        check = health.get(name)
        if check:
            current = (now - check["checked_at"]).total_seconds() <= max_age
            state = "Stale" if not current else ("Passing" if check["ok"] else "Failed")
            st.text(f"{label} · {state} · {stamp(check['checked_at'])} UTC")
        else:
            st.text(f"{label} · Awaiting first check")
    st.subheader("Quarantined records")
    if quarantined:
        table("Quarantine reasons in the past hour", [("Reason", ""), ("Records", "number"), ("Latest · UTC", "")], [
            [escape(row["reason"].replace("_", " ").capitalize()), str(row["records"]), stamp(row["latest"])]
            for row in quarantined
        ])
    else:
        st.info("No records entered quarantine in the past hour.")


@st.fragment(run_every=15)
def dashboard():
    st.title("Payment reconciliation")
    st.html('<p class="keyline">Live ledger · updates every 15 seconds</p>')
    state = st.session_state
    try:
        counts, quarantined, rows, health = overview(state.get("status", "open"), state.get("search", "").strip())
        stats(counts, quarantined)
        transaction_tab, quality_tab = st.tabs(["Transaction queue", "Data quality"])
        with transaction_tab:
            filter_col, search_col = st.columns([3, 2])
            with filter_col:
                st.selectbox(
                    "Status", ["open", "pending", "matched", "all"],
                    format_func=lambda value: STATUS.get(value, "All statuses"), key="status",
                )
            with search_col:
                st.text_input("Find a transaction", key="search", max_chars=80)
            queue(rows)
        with quality_tab:
            quality(quarantined, health)
    except psycopg2.Error:
        st.error("Ledger unavailable. Check PostgreSQL and refresh this page.")


st.set_page_config(page_title="Payment reconciliation", layout="wide")
st.html(STYLES.read_text())
dashboard()
