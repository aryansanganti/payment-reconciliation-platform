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
