"""Build a repeatable stream of synthetic payment and settlement events."""

from datetime import datetime, timedelta, timezone

BASE = datetime(2025, 1, 15, 9, tzinfo=timezone.utc)


def sample_event(tx, kind, amount, *, operation=None, event_id=None, at=BASE, currency="USD"):
    operation = operation or tx
    return {
        "schema_version": 1,
        "event_id": event_id or f"{kind}-{operation}",
        "transaction_id": tx,
        "operation_id": operation,
        "kind": kind,
        "amount_minor": amount,
        "currency": currency,
        "occurred_at": at.isoformat(),
    }


def demo_events(phase: str) -> list[dict]:
    if phase == "late":
        return [sample_event(
            "PAY-1024", "refund_settlement", 2400, operation="REF-1024",
            at=BASE + timedelta(days=2),
        )]
    events = []
    for number in range(1001, 1025):
        tx = f"PAY-{number}"
        amount = 4900 + (number - 1000) * 275
        currency = "EUR" if number % 5 == 0 else "USD"
        events.append(sample_event(tx, "capture", amount, currency=currency))
        if number not in {1004, 1016}:
            settled = amount - 725 if number == 1012 else amount
            events.append(sample_event(tx, "settlement", settled, currency=currency))
    events.extend([
        sample_event("PAY-1001", "capture", 5175, event_id="capture-PAY-1001-retry"),
        sample_event("PAY-1018", "refund", 1800, operation="REF-1018"),
        sample_event("PAY-1018", "refund_settlement", 1600, operation="REF-1018"),
        sample_event("PAY-1024", "refund", 2400, operation="REF-1024"),
        {**sample_event("PAY-1099", "capture", 9900), "schema_version": 2},
    ])
    return events
