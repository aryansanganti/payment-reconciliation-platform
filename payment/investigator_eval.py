"""Grade incident answer plans against labelled evidence-selection cases."""

import argparse
import json
import os
from pathlib import Path

from payment.investigate import Claim, gemini_plan, validate_selection


def grade(question, plan, claims):
    try:
        selection = {claim.ref for claim in validate_selection(plan, claims)}
    except ValueError:
        return "invalid"
    if not selection <= set(question["allowed"]):
        return "irrelevant"
    if not set(question["required"]) <= selection:
        return "incomplete"
    return "pass"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=Path("evaluations/investigator.json"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--live", action="store_true", help="Evaluate Gemini on the synthetic questions")
    args = parser.parse_args()
    fixture = json.loads(args.dataset.read_text())
    claims = [Claim(ref, text) for ref, text in fixture["claims"].items()]
    questions = {question["name"]: question for question in fixture["questions"]}
    if args.live:
        if not os.getenv("GEMINI_API_KEY"):
            parser.error("Set GEMINI_API_KEY before running the live evaluation.")
        from google.genai.errors import APIError
        from httpx import HTTPError
        results = []
        for name, question in questions.items():
            try:
                actual = grade(question, gemini_plan(question["question"], claims), claims)
            except (APIError, HTTPError, ValueError):
                actual = "provider_error"
            results.append({"name": name, "expected": "pass", "actual": actual})
    else:
        results = [
            {"name": case["name"], "expected": case["expected"],
             "actual": grade(questions[case["question"]], case["plan"], claims)}
            for case in fixture["candidates"]
        ]
    correct = sum(row["expected"] == row["actual"] for row in results)
    summary = {"mode": "live_gemini" if args.live else "labelled_offline_candidates",
               "correct": correct, "total": len(results), "cases": results}
    output = json.dumps(summary, indent=2) + "\n"
    if args.output:
        args.output.write_text(output)
    print(output, end="")
    return int(correct != len(results))


if __name__ == "__main__":
    raise SystemExit(main())
