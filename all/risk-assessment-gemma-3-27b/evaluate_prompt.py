import json
import hashlib
import argparse
from datetime import datetime, timezone
from pathlib import Path

from modules import config, prompts
from modules.processing import RiskWorker, RISK_LEVELS
from modules.vllm_client import VllmChatClient


parser = argparse.ArgumentParser()
parser.add_argument("--cases", default="test_cases.json")
parser.add_argument("--output", default="evaluation_results.json")
args = parser.parse_args()

tests = json.loads(
    Path(args.cases).read_text(encoding="utf-8")
)

if not tests:
    raise ValueError("No test cases found")

for case in tests:
    if case["expected"] not in RISK_LEVELS:
        raise ValueError(f"Invalid expected level: {case['id']}")

    if not case["text"].strip():
        raise ValueError(f"Empty test case: {case['id']}")

model_config = config.get_vllm_config()

worker = RiskWorker(
    pg_config={},
    es_config={"index": "", "source_index": ""},
    es_client=None,
    vllm_client=VllmChatClient.from_config(model_config),
    max_input_chars=24000
)

results = []
prompt_hash = hashlib.sha256(
    prompts.build_system_prompt().encode("utf-8")
).hexdigest()

print("\n===== RISK ASSESSMENT EVALUATION =====")
print("Model:", model_config["model"])
print("Test cases:", len(tests))
print("Prompt SHA256:", prompt_hash)

for case in tests:

    row = {
        "id": case["id"],
        "expected": case["expected"],
        "actual": None,
        "passed": False
    }

    try:
        assessment, parts = worker.assess_text(case["text"])

        row.update({
            "actual": assessment["band"],
            "passed": assessment["band"] == case["expected"],
            "text_ar": assessment["text_ar"],
            "text_en": assessment["text_en"]
        })

    except Exception as exc:
        row["error"] = str(exc)

    results.append(row)

    print(
        f"Test {row['id']} | "
        f"Expected: {row['expected']} | "
        f"Actual: {row['actual'] or 'ERROR'} | "
        f"{'PASS' if row['passed'] else 'FAIL'}",
        flush=True
    )

passed = sum(row["passed"] for row in results)
accuracy = passed / len(results) * 100

report = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "model": model_config["model"],
    "temperature": model_config["temperature"],
    "prompt_sha256": prompt_hash,
    "total": len(results),
    "passed": passed,
    "accuracy": accuracy,
    "results": results
}

Path(args.output).write_text(
    json.dumps(report, ensure_ascii=False, indent=2),
    encoding="utf-8"
)

print("\n===== FINAL RESULTS =====")
print(f"Passed: {passed}/{len(results)}")
print(f"Accuracy: {accuracy:.2f}%")

for band in RISK_LEVELS:
    group = [r for r in results if r["expected"] == band]
    correct = sum(r["passed"] for r in group)
    print(f"{band}: {correct}/{len(group)}")

print("Results saved to:", args.output)
