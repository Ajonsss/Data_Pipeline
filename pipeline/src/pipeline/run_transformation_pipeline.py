"""Run EduLITE's post-extraction ETL stages in order.

From the pipeline project root:
    uv run python src/pipeline/run_transformation_pipeline.py

Extraction is intentionally excluded. Retention is separate maintenance.
"""

import json
import subprocess
import sys
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parents[2]
STAGES = [
    ("Transformation Input", "transformation_input.py"),
    ("Data Profiling", "data_profiling.py"),
    ("Data Cleaning", "data_cleaning.py"),
    ("Transformation", "transformation.py"),
    ("Transformation Validation", "transformation_validation.py"),
    ("Transformation Acceptance", "transformation_acceptance.py"),
]
ACCEPTANCE_LOG = PIPELINE_DIR / "data" / "logs" / "transformation_acceptance_logs.jsonl"


def latest_acceptance_record():
    if not ACCEPTANCE_LOG.is_file():
        raise FileNotFoundError(f"Acceptance log was not created: {ACCEPTANCE_LOG}")
    with ACCEPTANCE_LOG.open("r", encoding="utf-8") as handle:
        lines = [line for line in handle if line.strip()]
    if not lines:
        raise ValueError("Acceptance log is empty.")
    record = json.loads(lines[-1])
    if "batch_id" not in record or "acceptance_decision" not in record:
        raise ValueError("Latest acceptance log entry is not a complete evaluation.")
    return record


def main():
    scripts_dir = PIPELINE_DIR / "src" / "pipeline"
    for number, (stage_name, filename) in enumerate(STAGES, start=1):
        script = scripts_dir / filename
        if not script.is_file():
            print(f"ERROR: Missing script: {script}", flush=True)
            return 1
        print(f"\n[{number}/{len(STAGES)}] Running {stage_name}...", flush=True)
        result = subprocess.run([sys.executable, str(script)], cwd=PIPELINE_DIR, check=False)
        if result.returncode != 0:
            print(f"\nSTOPPED: {stage_name} failed (exit code {result.returncode}).", flush=True)
            print("Review the error above and the relevant stage log before rerunning.", flush=True)
            return result.returncode
        print(f"COMPLETED: {stage_name}", flush=True)

    try:
        acceptance = latest_acceptance_record()
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"ERROR: Could not confirm acceptance outcome: {error}", flush=True)
        return 1

    decision = acceptance["acceptance_decision"]
    action = acceptance.get("pipeline_action")
    print("\n========== ETL HANDOVER SUMMARY ==========", flush=True)
    print(f"Batch ID: {acceptance['batch_id']}", flush=True)
    print(f"Acceptance: {decision}", flush=True)
    print(f"Pipeline action: {action}", flush=True)

    if decision == "APPROVED" and action == "PROCEED_TO_LOAD":
        print("Post-extraction pipeline finished. Batch is eligible for Load verification.", flush=True)
        return 0
    if decision == "MANUAL_REVIEW" and action == "HOLD_BATCH":
        print("Batch was processed but is ON HOLD. Do not load until reviewed and approved.", flush=True)
        return 0
    if decision == "REJECTED" and action == "STOP_AND_QUARANTINE":
        print("Batch was REJECTED. Do not load.", flush=True)
        return 1
    print("ERROR: Unrecognized acceptance decision/action combination.", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())
