"""Synthetic events and a checkpoint barrier used only by the Docker drill."""

import argparse
from datetime import datetime, timedelta, timezone
from threading import Event

from payment.demo import BASE, sample_event
from payment.kafka_io import consume, publish
from payment.operational_log import record

ORDER = "CHAOS-ORDER"
LATE = "CHAOS-LATE"
LATE_EVENT = "CHAOS-LATE-EVENT"
MISMATCH = "CHAOS-MISMATCH"


def events(phase):
    capture = sample_event(MISMATCH, "capture", 5000)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    return {
        "out-of-order": [sample_event(ORDER, "settlement", 7000)],
        "recover": [
            sample_event(ORDER, "capture", 7000),
            sample_event(LATE, "capture", 8000),
            sample_event(LATE, "settlement", 8000),
            sample_event(LATE, "refund", 1200, operation="CHAOS-REFUND"),
            sample_event(LATE_EVENT, "capture", 6000),
            sample_event(LATE_EVENT, "settlement", 6000),
            sample_event(LATE_EVENT, "refund_settlement", 300, operation="CHAOS-DELAYED-EVENT",
                         at=now - timedelta(hours=23)),
            capture,
            capture,
            {**capture, "event_id": "CHAOS-CAPTURE-RETRY"},
            sample_event(MISMATCH, "settlement", 4900),
            {**sample_event("CHAOS-SCHEMA", "capture", 1000), "schema_version": 99},
        ],
        "late-refund": [
            sample_event(LATE, "refund_settlement", 1200, operation="CHAOS-REFUND",
                         at=BASE + timedelta(hours=24)),
            sample_event(LATE_EVENT, "refund", 300, operation="CHAOS-DELAYED-EVENT",
                         at=now - timedelta(hours=24)),
        ],
    }[phase]


def pause_at_checkpoint():
    print("Ledger committed, Kafka offset pending", flush=True)
    Event().wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["out-of-order", "recover", "late-refund", "worker", "record-kill"])
    phase = parser.parse_args().phase
    if phase == "worker":
        consume(after_ledger_commit=pause_at_checkpoint, session_timeout_ms=6000)
    elif phase == "record-kill":
        record("consumer", "fault_drill_kill", exit_code=137, checkpoint="after_ledger_before_offset")
    else:
        publish(events(phase))


if __name__ == "__main__":
    main()
