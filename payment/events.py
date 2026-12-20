"""Versioned contract for the payment ledger and settlement feed."""

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone

KINDS = {"capture", "settlement", "refund", "refund_settlement"}
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}")
CURRENCY = re.compile(r"[A-Z]{3}")
TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})",
    re.ASCII,
)


class InvalidEvent(ValueError):
    """Payload cannot enter the ledger."""


@dataclass(frozen=True)
class Event:
    event_id: str
    transaction_id: str
    operation_id: str
    kind: str
    amount_minor: int
    currency: str
    occurred_at: datetime

    @classmethod
    def parse(cls, raw: bytes) -> "Event":
        try:
            data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_keys)
        except (UnicodeError, ValueError, RecursionError) as exc:
            raise InvalidEvent("invalid_json") from exc
        if not isinstance(data, dict):
            raise InvalidEvent("payload_must_be_object")
        version = data.get("schema_version")
        if type(version) is not int or version != 1:
            raise InvalidEvent("unsupported_schema_version")
        fields = {"schema_version", *cls.__dataclass_fields__}
        if data.keys() != fields:
            raise InvalidEvent("unexpected_fields")
        for field in ("event_id", "transaction_id", "operation_id"):
            if not _matches(IDENTIFIER, data[field]):
                raise InvalidEvent(f"invalid_{field}")
        if not isinstance(data["kind"], str) or data["kind"] not in KINDS:
            raise InvalidEvent("invalid_kind")
        if data["kind"] in {"capture", "settlement"} and data["operation_id"] != data["transaction_id"]:
            raise InvalidEvent("capture_and_settlement_require_transaction_operation_id")
        amount = data["amount_minor"]
        if type(amount) is not int or not 0 < amount <= 10**12:
            raise InvalidEvent("invalid_amount_minor")
        if not _matches(CURRENCY, data["currency"]):
            raise InvalidEvent("invalid_currency")
        try:
            timestamp = data["occurred_at"]
            if not _matches(TIMESTAMP, timestamp):
                raise ValueError("expected RFC 3339 timestamp")
            occurred_at = datetime.fromisoformat(timestamp).astimezone(timezone.utc)
        except (ValueError, OverflowError) as exc:
            raise InvalidEvent("invalid_occurred_at") from exc
        return cls(
            data["event_id"], data["transaction_id"], data["operation_id"],
            data["kind"], amount, data["currency"], occurred_at,
        )

    def business_payload(self) -> tuple:
        """Compare repeated deliveries independently of the envelope ID."""
        return (
            self.transaction_id, self.operation_id, self.kind, self.amount_minor,
            self.currency, self.occurred_at,
        )


def _matches(pattern: re.Pattern, value: object) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _unique_keys(pairs: list[tuple]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise InvalidEvent("duplicate_json_key")
    return result
