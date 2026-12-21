import json
from datetime import datetime, timezone
from unittest.mock import patch

import httpx
import pytest
from google import genai
from google.genai import types

from payment.incidents import GeminiSummaryError, ai_summary


@pytest.mark.parametrize("citation", [42, 99, True])
def test_gemini_tool_sends_minimal_evidence_and_validates_citations(monkeypatch, citation):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    now = datetime(2025, 1, 15, tzinfo=timezone.utc)
    snapshot = {
        "incident": {"transaction_id": "private-transaction", "status": "open",
                     "issues": ["missing_settlement"], "checked_at": now},
        "events": [{"receipt_id": 42, "event_id": "private-event", "operation_id": "private-operation",
                    "kind": "capture", "amount_minor": 900, "currency": "USD", "occurred_at": now}],
        "truncated": False,
    }
    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        if len(requests) == 1:
            part = {"functionCall": {"name": "get_incident_evidence", "args": {}, "id": "call-1"}}
        else:
            part = {"text": json.dumps({"summary": "Settlement missing.", "receipts": [citation]})}
        return httpx.Response(200, json={
            "candidates": [{"content": {"role": "model", "parts": [part]}, "finishReason": "STOP"}],
        })

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        sdk_client = genai.Client(api_key="test-key", http_options=types.HttpOptions(httpx_client=http))
        with patch("google.genai.Client", return_value=sdk_client):
            if citation == 42:
                assert ai_summary(snapshot)["receipts"] == [42]
            else:
                with pytest.raises(GeminiSummaryError, match="receipt references"):
                    ai_summary(snapshot)
    assert requests[0]["toolConfig"]["functionCallingConfig"]["mode"] == "ANY"
    assert requests[1]["contents"][1]["parts"][0]["functionCall"]["id"] == "call-1"
    payload = requests[1]["contents"][2]["parts"][0]["functionResponse"]
    assert payload["id"] == "call-1"
    assert payload["response"]["events"][0]["receipt_id"] == 42
    assert "private-" not in json.dumps(requests)
