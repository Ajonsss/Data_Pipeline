import argparse
import json
import subprocess
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = PROJECT_ROOT / "src" / "pipeline"
LOG_DIR = PROJECT_ROOT / "data" / "logs"
EXTRACTION_LOG = LOG_DIR / "extraction_logs.jsonl"

# Name, Python filename, fresh-result JSONL filename (first three and final
# stages are checked for newly appended results, not old results).
STAGES = [
    ("Transformation Input", "transformation_input.py", "transformation_logs.jsonl"),
    ("Data Profiling", "data_profiling.py", "profiling_logs.jsonl"),
    ("Data Cleaning", "data_cleaning.py", "cleaning_logs.jsonl"),
    ("Transformation", "transformation.py", "transformation_logs.jsonl"),
    ("Transformation Validation", "transformation_validation.py", "transformation_validation_logs.jsonl"),
    ("Transformation Acceptance", "transformation_acceptance.py", "transformation_acceptance_logs.jsonl"),
]


class PipelineError(RuntimeError):
    """Controlled pipeline stopping reason (avoid misleading success)."""


def announce(title):
    print(f"\n{'=' * 64}\n{title}\n{'=' * 64}", flush=True)


def file_offset(path):
    """Mark where a stage's newly appended log output must begin."""
    return path.stat().st_size if path.is_file() else 0


def newly_appended_records(path, starting_offset):
    """Read only records appended by the just-executed stage."""
    if not path.is_file():
        raise PipelineError(f"Stage did not create its log: {path}")
    with path.open("rb") as handle:
        handle.seek(starting_offset)
        block = handle.read()
    if not block.strip():
        raise PipelineError(f"Stage did not append a fresh result to {path.name}.")
    try:
        records = [json.loads(line) for line in block.decode("utf-8").splitlines() if line.strip()]
    except (UnicodeError, ValueError) as exc:
        raise PipelineError(f"Invalid newly written JSONL in {path.name}: {exc}") from exc
    if not records or not all(isinstance(entry, dict) for entry in records):
        raise PipelineError(f"No valid new log entries in {path.name}.")
    return records


def ensure_prefect_server(api_url: str = "http://127.0.0.1:4200/api", timeout_seconds: int = 45) -> str:
    """Ensure a local Prefect server is reachable so all ETL stages register Flow Runs."""
    import time
    import urllib.error
    import urllib.request

    health_url = api_url.rstrip("/") + "/health"

    def is_healthy() -> bool:
        try:
            with urllib.request.urlopen(health_url, timeout=2) as resp:
                return resp.status == 200
        except (urllib.error.URLError, OSError):
            return False

    if is_healthy():
        print("Prefect server already running: http://127.0.0.1:4200", flush=True)
        return api_url

    print("Starting Prefect server in background (http://127.0.0.1:4200)...", flush=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    server_log = (LOG_DIR / "prefect_server.log").open("ab")
    creationflags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "CREATE_NO_WINDOW", 0)
    subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn",
            "prefect.server.api.server:create_app",
            "--factory", "--host", "127.0.0.1", "--port", "4200",
        ],
        cwd=PROJECT_ROOT,
        stdout=server_log,
        stderr=server_log,
        creationflags=creationflags,
    )
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if is_healthy():
            print("Prefect server is ready: http://127.0.0.1:4200", flush=True)
            return api_url
        time.sleep(0.5)

    raise PipelineError(
        "Prefect server did not become ready in time (check data/logs/prefect_server.log). "
        "You can also run with --no-prefect."
    )


def run_script(name, filename, *arguments, disable_prefect=False, prefect_api_url=None):
    import os
    path = SCRIPTS_DIR / filename
    if not path.is_file():
        raise PipelineError(f"Missing pipeline script: {path}")
    announce(f"RUNNING: {name}")
    env = os.environ.copy()
    if disable_prefect:
        env["EDULITE_DISABLE_PREFECT"] = "1"
    elif prefect_api_url:
        env["PREFECT_API_URL"] = prefect_api_url
    try:
        result = subprocess.run(
            [sys.executable, str(path), *arguments],
            cwd=PROJECT_ROOT,
            env=env,
            check=False,
        )
    except OSError as exc:
        raise PipelineError(f"Unable to start {name}: {exc}") from exc
    if result.returncode != 0:
        raise PipelineError(
            f"{name} FAILED (exit code {result.returncode}). "
            "Downstream stages were NOT run. Read the error above."
        )
    print(f"COMPLETED: {name}", flush=True)


def check_required_files(load=False):
    required = [
        "extraction.py",
        "extraction_handover.py",
        *(filename for _, filename, _ in STAGES),
    ]
    if load:
        required.append("loading.py")
    missing = [name for name in required if not (SCRIPTS_DIR / name).is_file()]
    if missing:
        raise PipelineError(
            "Missing files in src/pipeline/: " + ", ".join(missing)
            + ". Install the handover-integrated pipeline files first."
        )

    # Prevent a silently installed OLD stage from loading mutable data/raw/.
    for name in ("transformation_input.py", "data_profiling.py", "data_cleaning.py"):
        source = (SCRIPTS_DIR / name).read_text(encoding="utf-8-sig")
        if "load_verified_handover" not in source:
            raise PipelineError(
                f"{name} is not the handover-enabled version. "
                "Replace it with the updated file before running ETL."
            )


def verify_handover(expected_run_id):
    """Use the SAME helper as Transformation Input, Profiling and Cleaning."""
    scripts_path = str(SCRIPTS_DIR)
    if scripts_path not in sys.path:
        sys.path.insert(0, scripts_path)
    try:
        from extraction_handover import load_verified_handover
        run_id, _, counts, folder = load_verified_handover()
    except Exception as exc:
        raise PipelineError(f"Extraction handover verification FAILED: {exc}") from exc

    if run_id != expected_run_id:
        raise PipelineError(
            f"Extraction run changed during ETL: expected {expected_run_id}, "
            f"but verified handover belongs to {run_id}."
        )
    return folder, counts


def check_latest_stage_log(label, log_name, start_offset, extraction_run_id, transformation=None):
    """Block stale logs and detect wrong Extraction/Transformation batch IDs."""
    entries = newly_appended_records(LOG_DIR / log_name, start_offset)
    if label == "Transformation Input":
        entries = [entry for entry in entries if entry.get("stage") == "TRANSFORMATION_INPUT"]
    if not entries:
        raise PipelineError(f"{label} did not append an expected log record.")
    record = entries[-1]

    if label in ("Transformation Input", "Data Profiling", "Data Cleaning"):
        if record.get("extraction_run_id") != extraction_run_id:
            raise PipelineError(
                f"{label} used the wrong Extraction run: "
                f"{record.get('extraction_run_id')} instead of {extraction_run_id}."
            )
        if record.get("status") != "SUCCESS":
            raise PipelineError(f"{label} did not report SUCCESS in its new log.")

    if label == "Transformation":
        if record.get("parent_run_id") != extraction_run_id:
            raise PipelineError(
                "Transformation parent Extraction run ID does not match the "
                "validated handover."
            )
        if record.get("status") not in ("SUCCESS", "WARNING"):
            raise PipelineError(f"Transformation reported {record.get('status')}.")
        if not record.get("batch_id") or not record.get("run_id"):
            raise PipelineError("Transformation did not log a valid batch/run ID.")

    if label == "Transformation Validation":
        if record.get("overall_status") not in ("SUCCESS", "WARNING"):
            raise PipelineError(
                f"Transformation Validation reported {record.get('overall_status')}."
            )

    if label == "Transformation Acceptance":
        if not transformation:
            raise PipelineError("Missing Transformation batch metadata.")
        if record.get("batch_id") != transformation.get("batch_id"):
            raise PipelineError("Acceptance log does not match the Transformation batch.")
        if record.get("transformation_run_id") != transformation.get("run_id"):
            raise PipelineError("Acceptance log Transformation run ID does not match.")
        if record.get("parent_extraction_run_id") != extraction_run_id:
            raise PipelineError("Acceptance log Extraction run ID does not match handover.")

    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--prefect-extraction", action="store_true",
        help="Track Extraction as a Prefect flow (enabled by default).",
    )
    parser.add_argument(
        "--no-prefect", action="store_true",
        help="Run all stages locally without starting or connecting to Prefect.",
    )
    parser.add_argument(
        "--load", action="store_true",
        help="Run Stage 3 Loading after APPROVED acceptance (enabled by default).",
    )
    parser.add_argument(
        "--no-load", action="store_true",
        help="Stop after Transformation Acceptance without running Stage 3 Loading.",
    )
    parser.add_argument(
        "--target-db", default=None,
        help="Optional SQLite target path for Stage 3 Loading.",
    )
    parser.add_argument(
        "--skip-load-tests", action="store_true",
        help="Skip running the Stage 3 Loading test suite after Loading completes.",
    )
    args = parser.parse_args()
    should_load = not args.no_load
    use_prefect = not args.no_prefect
    if args.target_db and not should_load:
        parser.error("--target-db cannot be used with --no-load")

    try:
        check_required_files(should_load)
        announce("EduLITE ETL: EXTRACTION -> VERIFIED HANDOVER -> TRANSFORMATION" + (" -> LOADING" if should_load else ""))
        print(f"Project root: {PROJECT_ROOT}", flush=True)
        print("Transformation source: verified Extraction handover (NOT data/raw/)", flush=True)

        prefect_api_url = None
        if use_prefect:
            prefect_api_url = ensure_prefect_server()

        extraction_log_start = file_offset(EXTRACTION_LOG)
        run_script(
            "Extraction Validation and Handover Creation",
            "extraction.py",
            *(() if use_prefect else ("--local",)),
            disable_prefect=not use_prefect,
            prefect_api_url=prefect_api_url,
        )
        new_attempts = [
            entry for entry in newly_appended_records(EXTRACTION_LOG, extraction_log_start)
            if entry.get("table_or_file_name") in ("PIPELINE_SUMMARY", "PIPELINE_ERROR")
        ]
        if not new_attempts:
            raise PipelineError("Extraction created no fresh PIPELINE_SUMMARY log.")
        latest = new_attempts[-1]
        if latest.get("table_or_file_name") != "PIPELINE_SUMMARY" or latest.get("extraction_status") != "SUCCESS":
            raise PipelineError("The current Extraction attempt did not succeed.")
        extraction_run_id = latest.get("pipeline_run_id")
        if not isinstance(extraction_run_id, str) or not extraction_run_id:
            raise PipelineError("Extraction success log has no valid pipeline_run_id.")

        folder, counts = verify_handover(extraction_run_id)
        announce("EXTRACTION HANDOVER VERIFIED")
        print(f"Extraction run: {extraction_run_id}", flush=True)
        print(f"Source folder:  {folder}", flush=True)
        for collection, count in counts.items():
            print(f"  {collection}: {count} records", flush=True)

        transformation = None
        for index, (label, filename, log_name) in enumerate(STAGES, start=1):
            # Every stage must continue to reference THIS successful handover.
            verify_handover(extraction_run_id)
            start_offset = file_offset(LOG_DIR / log_name)
            run_script(
                f"[{index}/{len(STAGES)}] {label}",
                filename,
                disable_prefect=not use_prefect,
                prefect_api_url=prefect_api_url,
            )
            record = check_latest_stage_log(
                label, log_name, start_offset, extraction_run_id, transformation
            )
            if label == "Transformation":
                transformation = record
            verify_handover(extraction_run_id)

        decision = record.get("acceptance_decision")
        action = record.get("pipeline_action")
        announce("FINAL ETL RESULT")
        print(f"Extraction run:    {extraction_run_id}")
        print(f"Transformation:    {transformation['batch_id']}")
        print(f"Acceptance:        {decision}")
        print(f"Pipeline action:   {action}")

        if decision == "APPROVED" and action == "PROCEED_TO_LOAD":
            if should_load:
                loading_log = LOG_DIR / "loading_logs.jsonl"
                load_offset = file_offset(loading_log)
                load_arguments = [
                    "--run-id", transformation["run_id"],
                    "--batch-id", transformation["batch_id"],
                ]
                if args.target_db:
                    load_arguments.extend(["--database", args.target_db])
                run_script(
                    "Stage 3 Loading (Approved Handover)",
                    "loading.py",
                    *load_arguments,
                    disable_prefect=not use_prefect,
                    prefect_api_url=prefect_api_url,
                )
                load_entries = newly_appended_records(loading_log, load_offset)
                loaded = load_entries[-1]
                if (loaded.get("transformation_run_id") != transformation["run_id"]
                        or loaded.get("batch_id") != transformation["batch_id"]):
                    raise PipelineError("Loading report does not match the approved Transformation batch.")
                if loaded.get("status") in ("SUCCESS", "SKIPPED"):
                    print(f"LOAD COMPLETE: {loaded['status']}; "
                          f"batch_id={loaded['batch_id']}, "
                          f"inserted={loaded['records_inserted']}, updated={loaded['records_updated']}", flush=True)
                    if not args.skip_load_tests:
                        test_runner = PROJECT_ROOT / "tests" / "run_loading_tests.py"
                        if test_runner.is_file():
                            announce("RUNNING: Stage 3 Loading Test Suite (Cases 1–8)")
                            test_result = subprocess.run(
                                [sys.executable, str(test_runner)],
                                cwd=PROJECT_ROOT,
                                check=False,
                            )
                            if test_result.returncode != 0:
                                raise PipelineError(
                                    f"Stage 3 Loading Test Suite FAILED (exit code {test_result.returncode})."
                                )
                            print("COMPLETED: Stage 3 Loading Test Suite (Cases 1–8)", flush=True)
                    if use_prefect:
                        print("Prefect Dashboard UI: http://127.0.0.1:4200", flush=True)
                    return 0
                if loaded.get("status") == "MANUAL_REVIEW":
                    print("LOAD HELD: Non-critical Load warnings require reviewer approval; no rows were written.")
                    return 0
                raise PipelineError(f"Loading reported {loaded.get('status')}.")
            print("SUCCESS: Accepted batch is eligible for Load verification (omit --no-load to load).")
            return 0
        if decision == "MANUAL_REVIEW" and action == "HOLD_BATCH":
            print("COMPLETED WITH HOLD: Batch needs manual review; do NOT load.")
            return 0
        if decision == "REJECTED" and action == "STOP_AND_QUARANTINE":
            print("FAILED ACCEPTANCE: Batch rejected; do NOT load.")
            return 1
        raise PipelineError(f"Unexpected Acceptance decision/action: {decision} / {action}")

    except (PipelineError, OSError, UnicodeError) as exc:
        print(f"\nPIPELINE STOPPED: {exc}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
