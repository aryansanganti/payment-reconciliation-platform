import json

import pytest

from payment.demo import sample_event
from payment.events import Event, InvalidEvent


@pytest.mark.parametrize(("field", "value", "reason"), [
    ("amount_minor", True, "invalid_amount_minor"),
    ("amount_minor", 1.5, "invalid_amount_minor"),
    ("occurred_at", "2025-01-15T00:00:00", "invalid_occurred_at"),
    ("currency", "usd", "invalid_currency"),
    ("schema_version", True, "unsupported_schema_version"),
    ("kind", [], "invalid_kind"),
    ("operation_id", "unrelated", "capture_and_settlement_require_transaction_operation_id"),
])
def test_invalid_fields(field, value, reason):
    payload = {**sample_event("p-1", "capture", 100), field: value}
    with pytest.raises(InvalidEvent, match=reason):
        Event.parse(json.dumps(payload).encode())
