import gc
import json
import os
import sqlite3
import sys
import time
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from bson import json_util
from dotenv import load_dotenv
from pymongo import MongoClient

PIPELINE_DIR = Path(__file__).resolve().parent
SRC_DIR = PIPELINE_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
if str(PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(PIPELINE_DIR))

load_dotenv(PIPELINE_DIR / ".env")
os.environ["PREFECT_LOGGING_LEVEL"] = "WARNING"


def _ensure_prefect_importable():
    """
    If Windows Application Control blocks Prefect's compiled `_whenever` DLL,
    provide a lightweight pass-through shim for `@flow` / `@task` so the
    EduLITE pipeline logic still executes identically.
    """
    try:
        import prefect  # noqa: F401
        from prefect import flow, task  # noqa: F401
    except ImportError:
        stub = types.ModuleType("prefect")

        def _decorator(*d_args, **d_kwargs):
            def wrap(func):
                func.fn = func
                return func

            if len(d_args) == 1 and callable(d_args[0]) and not d_kwargs:
                return wrap(d_args[0])
            return wrap

        stub.flow = _decorator
        stub.task = _decorator
        sys.modules["prefect"] = stub


_ensure_prefect_importable()

import run_etl_demo
from pipeline import (
    data_cleaning,
    data_profiling,
    extraction,
    load_storage,
    transformation,
    transformation_acceptance,
    transformation_input,
    transformation_validation,
)

SYSTEM_DATABASES = {"admin", "local", "config"}
REQUIRED_COLLECTIONS = tuple(extraction.COLLECTIONS)


def get_mongo_uri() -> str:
    mongo_uri = os.getenv("MONGO_URI")
    if not mongo_uri:
        raise ValueError("MONGO_URI must be set in pipeline/.env")
    return mongo_uri


def reset_storage() -> dict:
    gc.collect()
    removed_csvs = 0
    if load_storage.CSV_DIR.is_dir():
        for f in load_storage.CSV_DIR.glob("*.csv"):
            f.unlink()
            removed_csvs += 1
    db_removed = False
    if load_storage.DB_PATH.is_file():
        try:
            load_storage.DB_PATH.unlink()
            db_removed = True
        except PermissionError:
            conn = sqlite3.connect(load_storage.DB_PATH)
            conn.execute("DELETE FROM term_grade_results")
            conn.execute("DELETE FROM student_subject_results")
            conn.commit()
            conn.close()
            db_removed = True
    return {
        "status": "OK",
        "sqlite_db_removed": db_removed,
        "csv_files_removed": removed_csvs,
    }


def _stage_local_input(payload: dict, run_id: str):
    """
    Validate and save Postman JSON input into local data/raw/*.json and
    data/logs/extraction_logs.jsonl using extraction.validate_records().
    Never touches MongoDB Atlas.
    """
    run_etl_demo.RAW_DIR.mkdir(parents=True, exist_ok=True)
    run_etl_demo.LOG_DIR.mkdir(parents=True, exist_ok=True)

    pipeline_start = time.monotonic()
    start_ts = extraction.timestamp()
    collection_logs = []

    for col_name in REQUIRED_COLLECTIONS:
        records = payload[col_name]
        dst_file = run_etl_demo.RAW_DIR / f"{col_name}.json"
        dst_file.write_text(json_util.dumps(records, indent=2), encoding="utf-8")

        validation = extraction.validate_records(col_name, records)
        validation["record_counts_match"] = True
        validation["output_file_exists"] = dst_file.is_file()

        passed = (
            validation["required_fields_present"]
            and validation["required_identifiers_present"]
            and validation["primary_key_unique"]
            and validation["record_counts_match"]
            and validation["output_file_exists"]
        )

        meta = {
            "pipeline_run_id": run_id,
            "table_or_file_name": col_name,
            "output_file": str(dst_file),
            "extraction_start_timestamp": start_ts,
            "extraction_end_timestamp": extraction.timestamp(),
            "extraction_status": "SUCCESS" if passed else "FAILED",
            "records_read": len(records),
            "records_extracted": len(records),
            "records_rejected": validation["invalid_record_count"],
            "extraction_window": "FULL",
            "validation_results": validation,
            "error_message": None if passed else (
                f"{col_name}: failed extraction validation "
                f"(missing_fields={validation['missing_field_count']}, "
                f"missing_ids={validation['missing_identifier_count']}, "
                f"duplicate_ids={validation['duplicate_id_count']})"
            ),
            "extraction_duration_seconds": round(time.monotonic() - pipeline_start, 3),
        }
        extraction.write_log(meta)
        collection_logs.append(meta)
        print(
            f"{col_name}: read={meta['records_read']}, saved={meta['records_extracted']}, "
            f"flagged={meta['records_rejected']}, status={meta['extraction_status']}"
        )

    all_ok = all(item["extraction_status"] == "SUCCESS" for item in collection_logs)
    summary = {
        "pipeline_run_id": run_id,
        "table_or_file_name": "PIPELINE_SUMMARY",
        "extraction_start_timestamp": start_ts,
        "extraction_end_timestamp": extraction.timestamp(),
        "extraction_status": "SUCCESS" if all_ok else "FAILED",
        "records_read": sum(x["records_read"] for x in collection_logs),
        "records_extracted": sum(x["records_extracted"] for x in collection_logs),
        "records_rejected": sum(x["records_rejected"] for x in collection_logs),
        "extraction_window": "FULL",
        "validation_results": {
            "source_connection": True,
            "required_collections": True,
            "all_collections_completed": True,
            "all_collection_checks_passed": all_ok,
        },
        "error_message": None if all_ok else (
            "One or more collection extraction validation checks failed. Handover is blocked."
        ),
        "extraction_duration_seconds": round(time.monotonic() - pipeline_start, 3),
    }
    extraction.write_log(summary)
    return summary, collection_logs


def _extract_live_from_mongodb_readonly(database_name: str, run_id: str):
    """Read-only live extraction from MongoDB Atlas."""
    mongo_uri = get_mongo_uri()
    pipeline_start = time.monotonic()
    pipeline_start_ts = extraction.timestamp()
    collection_logs = []

    with MongoClient(mongo_uri, serverSelectionTimeoutMS=10000) as client:
        client.admin.command("ping")
        if database_name not in client.list_database_names():
            raise LookupError(f"Database '{database_name}' does not exist on MongoDB Atlas.")

        database = client[database_name]
        available = set(database.list_collection_names())
        missing = set(REQUIRED_COLLECTIONS) - available
        if missing:
            raise ValueError(f"Required collections missing in '{database_name}': {sorted(missing)}")

        for col_name in REQUIRED_COLLECTIONS:
            collection_logs.append(extraction.extract_collection(database, col_name, run_id))

    all_ok = len(collection_logs) == len(REQUIRED_COLLECTIONS) and all(
        item["extraction_status"] == "SUCCESS" for item in collection_logs
    )
    summary = {
        "pipeline_run_id": run_id,
        "table_or_file_name": "PIPELINE_SUMMARY",
        "source_database": database_name,
        "extraction_start_timestamp": pipeline_start_ts,
        "extraction_end_timestamp": extraction.timestamp(),
        "extraction_status": "SUCCESS" if all_ok else "FAILED",
        "records_read": sum(x["records_read"] for x in collection_logs),
        "records_extracted": sum(x["records_extracted"] for x in collection_logs),
        "records_rejected": sum(x["records_rejected"] for x in collection_logs),
        "extraction_window": "FULL",
        "validation_results": {
            "source_connection": True,
            "required_collections": True,
            "all_collections_completed": len(collection_logs) == len(REQUIRED_COLLECTIONS),
            "all_collection_checks_passed": all_ok,
        },
        "error_message": None if all_ok else (
            "One or more collection extraction or validation checks failed. Handover is blocked."
        ),
        "extraction_duration_seconds": round(time.monotonic() - pipeline_start, 3),
    }
    extraction.write_log(summary)
    return summary, collection_logs


def _execute_local_pipeline(
    dataset_name: str,
    source_label: str,
    run_id: str,
    extract_fn,
    reset_db: bool = False,
):
    """
    Run the full EduLITE ETL pipeline locally and return a clear,
    Postman-friendly status & stage-by-stage report.
    """
    run_etl_demo.reset_working_data()
    steps = {}

    # 1. Extract / Validate raw input
    steps["1_extract"] = run_etl_demo.capture_step(extract_fn)
    ext_err = steps["1_extract"]["error"]
    if ext_err and ext_err.startswith("LookupError:"):
        return 404, {
            "status": "FAILED",
            "dataset_name": dataset_name,
            "source": source_label,
            "errors": [ext_err],
        }

    ext_result = steps["1_extract"]["result"]
    ext_summary = ext_result[0] if ext_result else {"extraction_status": "FAILED"}
    ext_col_logs = ext_result[1] if ext_result else []
    raw_ready = all((run_etl_demo.RAW_DIR / f"{c}.json").is_file() for c in REQUIRED_COLLECTIONS)

    # 2. Handover gate
    steps["2_handover"] = run_etl_demo.capture_step(transformation_input.transformation_input_flow)

    # 3. Data profiling (when extraction succeeded)
    if ext_summary.get("extraction_status") == "SUCCESS":
        steps["3_profiling"] = run_etl_demo.capture_step(data_profiling.main)

    # 4-8. Clean, Transform, Validate, Acceptance, Load (local only)
    manifest = None
    trn_run_id = None
    decision = "REJECTED"
    action = "STOP_AND_QUARANTINE"
    trn_meta = None

    if raw_ready:
        steps["4_cleaning"] = run_etl_demo.capture_step(data_cleaning.main)
        steps["5_transformation"] = run_etl_demo.capture_step(transformation.transform_data.fn)
        trn_meta = steps["5_transformation"]["result"]
        steps["6_validation"] = run_etl_demo.capture_step(
            transformation_validation.validate_transformed_data.fn
        )
        steps["7_acceptance"] = run_etl_demo.capture_step(
            transformation_acceptance.evaluate_transformation_acceptance.fn
        )
        manifest = steps["7_acceptance"]["result"]
        if manifest:
            trn_run_id = manifest.get("transformation_run_id")
            decision = manifest.get("acceptance_decision", "REJECTED")
            action = manifest.get("pipeline_action", "STOP_AND_QUARANTINE")

        # 8. Load to local CSV + local SQLite (blocked if not APPROVED or if extraction failed)
        if ext_summary.get("extraction_status") != "SUCCESS":
            steps["8_load_storage"] = {
                "output": "[LOAD BLOCKED] Stage 1 extraction failed; handover to Load is blocked.",
                "error": "RuntimeError: Load blocked because Stage 1 extraction failed.",
                "result": None,
            }
        else:
            steps["8_load_storage"] = run_etl_demo.capture_step(
                load_storage.load_approved_batch, trn_run_id or "UNAVAILABLE", dataset_name, reset_db
            )

    # Collect genuine logs
    rejected_log_path = run_etl_demo.LOG_DIR / "rejected_records.jsonl"
    rejected_records = [
        json.loads(line)
        for line in rejected_log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ] if rejected_log_path.exists() else []

    quarantine_log_path = run_etl_demo.LOG_DIR / "transformation_quarantine.jsonl"
    quarantine_records = [
        json.loads(line)
        for line in quarantine_log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ] if quarantine_log_path.exists() else []

    val_log_path = run_etl_demo.LOG_DIR / "transformation_validation_logs.jsonl"
    val_logs = [
        json.loads(line)
        for line in val_log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ] if val_log_path.exists() else []
    val_summary = val_logs[-1] if val_logs else None

    load_step = steps.get("8_load_storage", {"error": "Load skipped.", "result": None})

    # Build human-readable error list
    errors = []
    for cl in ext_col_logs:
        if cl.get("extraction_status") != "SUCCESS" and cl.get("error_message"):
            errors.append(f"[EXTRACT] {cl['error_message']}")
    if steps["2_handover"]["error"]:
        errors.append(f"[HANDOVER] {steps['2_handover']['error']}")
    for r in rejected_records[:10]:
        errors.append(f"[CLEANING] {r['table']} (id={r['record_id']}): {'; '.join(r['reasons'])}")
    if len(rejected_records) > 10:
        errors.append(f"[CLEANING] ... and {len(rejected_records) - 10} more rejected record(s)")
    for q in quarantine_records[:10]:
        errors.append(f"[TRANSFORM QUARANTINE {q['rule_id']}] {q['rejection_reason']} -> {q['record_reference']}")
    if val_summary and val_summary.get("overall_status") == "FAILED":
        for chk in val_summary.get("validation_results", []):
            if chk.get("status") == "FAILED":
                errors.append(f"[VALIDATION] {chk['check_name']}: {chk['details']}")
    if manifest:
        for cf in manifest.get("critical_failures", []):
            errors.append(f"[ACCEPTANCE] {cf}")
    if load_step["error"]:
        errors.append(f"[LOAD] {load_step['error']}")

    # Determine overall status purely from actual pipeline outcome
    extraction_ok = ext_summary.get("extraction_status") == "SUCCESS"
    has_cleaning_rejections = len(rejected_records) > 0
    is_approved_and_loaded = (
        extraction_ok
        and not has_cleaning_rejections
        and decision == "APPROVED"
        and load_step["error"] is None
    )
    is_manual_review = extraction_ok and decision == "MANUAL_REVIEW"

    # Note: If cleaning rejected bad records (e.g. negative score or bad grade) even though
    # extraction passed, flag as FAILED if nothing loaded or surface WARNING/FAILED clearly.
    if is_approved_and_loaded:
        status_code = 200
        overall_status = "SUCCESS"
    elif extraction_ok and decision == "APPROVED" and load_step["error"] is None and has_cleaning_rejections:
        status_code = 200
        overall_status = "SUCCESS_WITH_WARNINGS"
    elif is_manual_review:
        status_code = 200
        overall_status = "MANUAL_REVIEW"
    else:
        status_code = 422
        overall_status = "FAILED"

    stage_status = {
        "1_extract": ext_summary.get("extraction_status", "FAILED"),
        "2_handover": "SUCCESS" if steps["2_handover"]["error"] is None else "BLOCKED",
        "3_profiling": "SUCCESS" if "3_profiling" in steps and steps["3_profiling"]["error"] is None else "SKIPPED",
        "4_cleaning": (
            f"REJECTED ({len(rejected_records)} records)"
            if rejected_records
            else ("SUCCESS (0 rejected)" if "4_cleaning" in steps else "SKIPPED")
        ),
        "5_transformation": (trn_meta.get("status") if isinstance(trn_meta, dict) else "FAILED"),
        "6_validation": (val_summary.get("overall_status") if val_summary else "SKIPPED"),
        "7_acceptance": f"{decision} ({action})",
        "8_load_storage": (
            "LOADED (Local CSV + Local SQLite)"
            if load_step["error"] is None and load_step["result"] is not None
            else "BLOCKED"
        ),
    }

    load_res = load_step["result"]
    response = {
        "status": overall_status,
        "dataset_name": dataset_name,
        "source": source_label,
        "mongodb_atlas_modified": False,
        "stage_status": stage_status,
        "counts": {
            "records_read": ext_summary.get("records_read", 0),
            "cleaning_rejected": len(rejected_records),
            "transformation_quarantined": len(quarantine_records),
            "term_grades_loaded": load_res["term_rows_loaded"] if load_res else 0,
            "student_subjects_loaded": load_res["subject_rows_loaded"] if load_res else 0,
        },
        "errors": errors,
        "warnings": manifest.get("warnings", []) if manifest else [],
        "transformed_results": (
            {
                "student_subject_summary": load_res["subject_rows"],
                "term_grade_details": load_res["term_rows"],
            }
            if load_res
            else None
        ),
        "storage": (
            {
                "term_csv": load_res["term_csv"],
                "subject_csv": load_res["subject_csv"],
                "sqlite_db": load_res["db_path"],
                "total_term_rows_in_db": load_res["total_term_in_db"],
                "total_subject_rows_in_db": load_res["total_subject_in_db"],
            }
            if load_res
            else None
        ),
        "run_ids": {
            "extraction_run_id": run_id,
            "transformation_run_id": trn_run_id,
        },
    }
    return status_code, response


class EduLiteETLHandler(BaseHTTPRequestHandler):
    def _send_json(self, status_code: int, payload: dict):
        body = json.dumps(payload, indent=2, default=str).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"

        if path == "/health":
            return self._send_json(200, {
                "status": "OK",
                "service": "EduLITE Local-Safe Interactive ETL API",
                "mongodb_atlas_mode": "READ_ONLY",
                "endpoints": [
                    "POST /etl/run  (Send JSON dataset in Postman Body — 100% local)",
                    "GET /storage/summary  (Inspect local CSV & SQLite outputs)",
                    "DELETE /storage/reset  (Clear local CSV & SQLite outputs)",
                    "GET /mongo/databases  (Read-only list of Atlas databases)",
                    "POST /etl/mongo/run/{database_name}  (Read-only extract from Atlas -> local ETL)",
                ],
            })

        if path == "/mongo/databases":
            try:
                with MongoClient(get_mongo_uri(), serverSelectionTimeoutMS=8000) as client:
                    client.admin.command("ping")
                    db_names = sorted(
                        name for name in client.list_database_names()
                        if name not in SYSTEM_DATABASES
                    )
                    databases = {}
                    for db_name in db_names:
                        db = client[db_name]
                        cols = set(db.list_collection_names())
                        counts = {
                            c: db[c].count_documents({})
                            for c in REQUIRED_COLLECTIONS
                            if c in cols
                        }
                        databases[db_name] = {
                            "access_mode": "READ_ONLY",
                            "has_all_5_required_collections": set(REQUIRED_COLLECTIONS).issubset(cols),
                            "record_counts": counts,
                        }
                return self._send_json(200, {
                    "status": "OK",
                    "atlas_ping": True,
                    "access_mode": "READ_ONLY",
                    "database_count": len(databases),
                    "databases": databases,
                })
            except Exception as exc:
                return self._send_json(500, {"status": "ERROR", "error": str(exc)})

        if path == "/storage/summary":
            if not load_storage.DB_PATH.is_file():
                return self._send_json(200, {
                    "status": "EMPTY",
                    "message": "No local outputs stored yet. Send a valid JSON dataset to POST /etl/run.",
                    "sqlite_warehouse": {
                        "term_grade_results_count": 0,
                        "student_subject_results_count": 0,
                    },
                    "csv_files": [],
                })
            conn = sqlite3.connect(load_storage.DB_PATH)
            conn.row_factory = sqlite3.Row
            term_rows = [dict(r) for r in conn.execute("SELECT * FROM term_grade_results").fetchall()]
            subject_rows = [dict(r) for r in conn.execute("SELECT * FROM student_subject_results").fetchall()]
            conn.close()
            csv_files = sorted(load_storage.CSV_DIR.glob("*.csv")) if load_storage.CSV_DIR.is_dir() else []
            return self._send_json(200, {
                "status": "OK",
                "sqlite_warehouse": {
                    "path": str(load_storage.DB_PATH),
                    "size_bytes": load_storage.DB_PATH.stat().st_size,
                    "term_grade_results_count": len(term_rows),
                    "student_subject_results_count": len(subject_rows),
                    "student_subject_results": subject_rows,
                    "term_grade_results_sample": term_rows[:10],
                },
                "csv_files": [
                    {
                        "filename": f.name,
                        "path": str(f),
                        "size_bytes": f.stat().st_size,
                    }
                    for f in csv_files
                ],
            })

        return self._send_json(404, {"error": f"Endpoint not found: {path}"})

    def do_DELETE(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        if path == "/storage/reset":
            return self._send_json(200, reset_storage())
        return self._send_json(404, {"error": f"Endpoint not found: {path}"})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        query = parse_qs(parsed.query)
        reset_db = query.get("reset_db", ["false"])[0].lower() in ("1", "true", "yes")

        # Main interactive Postman Input endpoint (100% local, zero Atlas writes)
        if path == "/etl/run":
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else ""
            if not raw_body.strip():
                return self._send_json(400, {
                    "status": "FAILED",
                    "mongodb_atlas_modified": False,
                    "errors": [
                        "Empty request body. Send a JSON dataset in Postman Body -> raw -> JSON "
                        "containing: dataset_name, sections, subjects, students, assessments, assessmentScores."
                    ],
                })
            try:
                payload = json_util.loads(raw_body)
            except Exception as exc:
                return self._send_json(400, {
                    "status": "FAILED",
                    "mongodb_atlas_modified": False,
                    "errors": [f"Invalid JSON syntax in Postman Body: {exc}"],
                })

            if not isinstance(payload, dict):
                return self._send_json(400, {
                    "status": "FAILED",
                    "mongodb_atlas_modified": False,
                    "errors": ["JSON body must be an object containing the 5 EduLITE collections."],
                })

            missing = [c for c in REQUIRED_COLLECTIONS if c not in payload]
            if missing:
                return self._send_json(400, {
                    "status": "FAILED",
                    "mongodb_atlas_modified": False,
                    "errors": [f"Missing required collections in JSON input: {missing}"],
                })

            for c in REQUIRED_COLLECTIONS:
                if not isinstance(payload[c], list):
                    return self._send_json(400, {
                        "status": "FAILED",
                        "mongodb_atlas_modified": False,
                        "errors": [f"Collection '{c}' must be a JSON array."],
                    })

            dataset_name = str(payload.get("dataset_name") or "postman_input_dataset").strip()
            run_id = f"EXT_LOCAL_{dataset_name.upper()}"
            status_code, result = _execute_local_pipeline(
                dataset_name=dataset_name,
                source_label="Postman JSON Body (100% Local)",
                run_id=run_id,
                extract_fn=lambda: _stage_local_input(payload, run_id),
                reset_db=reset_db,
            )
            return self._send_json(status_code, result)

        # Read-only extract from any live MongoDB Atlas database -> local ETL
        if path.startswith("/etl/mongo/run/"):
            database_name = path.removeprefix("/etl/mongo/run/").strip("/")
            if not database_name:
                return self._send_json(400, {"status": "FAILED", "errors": ["Database name is required."]})
            run_id = f"EXT_ATLAS_{database_name.upper()}"
            status_code, result = _execute_local_pipeline(
                dataset_name=database_name,
                source_label=f"MongoDB Atlas Read-Only ({database_name})",
                run_id=run_id,
                extract_fn=lambda: _extract_live_from_mongodb_readonly(database_name, run_id),
                reset_db=reset_db,
            )
            return self._send_json(status_code, result)

        return self._send_json(404, {"error": f"Endpoint not found: {path}"})


def main():
    host = "127.0.0.1"
    port = 8000
    server = ThreadingHTTPServer((host, port), EduLiteETLHandler)
    print(f"EduLITE Interactive Local-Safe ETL API running at http://{host}:{port}")
    print("POST /etl/run accepts Postman JSON Body (100% local, zero Atlas writes).")
    server.serve_forever()


if __name__ == "__main__":
    main()
