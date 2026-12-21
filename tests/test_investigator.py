import json
from pathlib import Path

import pytest

from payment.investigate import Claim, validate_selection
from payment.investigator_eval import grade

FIXTURE = json.loads(Path("evaluations/investigator.json").read_text())
CLAIMS = [Claim(ref, text) for ref, text in FIXTURE["claims"].items()]
QUESTIONS = {question["name"]: question for question in FIXTURE["questions"]}


@pytest.mark.parametrize("case", FIXTURE["candidates"], ids=lambda case: case["name"])
def test_labelled_investigator_candidates(case):
    assert grade(QUESTIONS[case["question"]], case["plan"], CLAIMS) == case["expected"]


@pytest.mark.parametrize("plan", [
    [],
    {"claims": []},
    {"claims": ["sql-window", "sql-window"]},
    {"claims": [1012]},
    {"claims": "tx-PAY-1012"},
])
def test_malformed_plans_are_rejected(plan):
    with pytest.raises(ValueError):
        validate_selection(plan, CLAIMS)


def test_gemini_receives_scoped_claims_and_returns_only_references(monkeypatch):
    from unittest.mock import patch

    import httpx
    from google import genai
    from google.genai import types

    from payment.investigate import gemini_plan

    monkeypatch.setenv("GEMINI_API_KEY", "test-key")
    captured = []

    def respond(request):
        captured.append(json.loads(request.content))
        return httpx.Response(200, json={"candidates": [{
            "content": {"role": "model", "parts": [{"text": '{"claims":["rerun-dbt"]}'}]},
            "finishReason": "STOP",
        }]})

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        sdk = genai.Client(api_key="test-key", http_options=types.HttpOptions(httpx_client=http))
        with patch("google.genai.Client", return_value=sdk):
            result = gemini_plan(QUESTIONS["rerun"]["question"], CLAIMS)
    assert grade(QUESTIONS["rerun"], result, CLAIMS) == "pass"
    content = json.loads(captured[0]["contents"][0]["parts"][0]["text"])
    assert set(content) == {"question", "evidence"}
    assert content["evidence"]["rerun-dbt"] == FIXTURE["claims"]["rerun-dbt"]
    assert captured[0]["generationConfig"]["responseMimeType"] == "application/json"
