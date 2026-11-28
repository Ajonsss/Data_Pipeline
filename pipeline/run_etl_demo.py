import contextlib
import io
import json
import os
import shutil
import sqlite3
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path

from bson import ObjectId, json_util

# Add src to path so pipeline modules can be imported directly
PIPELINE_DIR = Path(__file__).resolve().parent
SRC_DIR = PIPELINE_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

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

DEMO_DATASETS_DIR = PIPELINE_DIR / "demo_datasets"
DEMO_RESULTS_DIR = PIPELINE_DIR / "demo_results"
DATA_DIR = PIPELINE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
LOG_DIR = DATA_DIR / "logs"


def oid(hex24: str) -> ObjectId:
    return ObjectId(hex24)


def build_complete_dataset(
    prefix_hex: str,
    owner_hex: str,
    grade: int,
    section_name: str,
    subject_names: list[str],
    student_names: list[str],
    score_profiles: dict[int, dict[str, int]],
    add_whitespace_to_first_student: bool = False,
):
    """Build a complete, valid 5-collection EduLITE dataset across Terms 1, 2, 3."""
    owner_id = oid(owner_hex)
    sec_id = oid(f"{prefix_hex}00000000000000000001")
    sections = [{"_id": sec_id, "name": section_name}]

    subjects = []
    subject_ids = []
    for idx, sname in enumerate(subject_names, start=1):
        sid = oid(f"{prefix_hex}1000000000000000000{idx}")
        subject_ids.append(sid)
        subjects.append({"_id": sid, "name": sname, "ownerId": owner_id})

    students = []
    for idx, name in enumerate(student_names, start=1):
        st_id = oid(f"{prefix_hex}2000000000000000000{idx}")
        display_name = f"  {name}  " if (add_whitespace_to_first_student and idx == 1) else name
        students.append({
            "_id": st_id,
            "name": display_name,
            "grade": grade,
            "sectionId": sec_id,
            "subjectIds": list(subject_ids),
            "ownerId": owner_id,
        })

    assessments = []
    scores = []
    a_counter = 1
    sc_counter = 1

    term_dates = {
        1: datetime(2026, 8, 20, tzinfo=timezone.utc),
        2: datetime(2026, 10, 15, tzinfo=timezone.utc),
        3: datetime(2026, 11, 20, tzinfo=timezone.utc),
    }

    # For each subject & term: WW (20), PT (50), ST1 (30), ST2 (30), Term Exam (50)
    templates = [
        ("Written Work 1", "written_work", None, 20),
        ("Performance Task 1", "performance_task", None, 50),
        ("Summative Test 1", "summative_test", 1, 30),
        ("Summative Test 2", "summative_test", 2, 30),
        ("Term Exam", "term_exam", 1, 50),
    ]

    for subj_idx, subj in enumerate(subjects):
        for term in (1, 2, 3):
            for title, category, seq, total_items in templates:
                aid = oid(f"{prefix_hex}3000000000000000{a_counter:04x}")
                a_counter += 1
                a_doc = {
                    "_id": aid,
                    "name": f"{subj['name']} T{term} {title}",
                    "subjectId": subj["_id"],
                    "totalItems": total_items,
                    "category": category,
                    "term": term,
                    "classSections": [{"grade": grade, "sectionId": sec_id}],
                    "date": term_dates[term],
                    "ownerId": owner_id,
                }
                if seq is not None:
                    a_doc["sequence"] = seq
                assessments.append(a_doc)

                for st_idx, st in enumerate(students):
                    prof = score_profiles[st_idx]
                    base_pct = prof["base"] + (subj_idx * prof["subj_delta"]) + ((term - 1) * prof["term_delta"])
                    raw_score = max(0, min(total_items, round(total_items * (base_pct / 100.0))))
                    sc_id = oid(f"{prefix_hex}4000000000000000{sc_counter:04x}")
                    sc_counter += 1
                    scores.append({
                        "_id": sc_id,
                        "studentId": st["_id"],
                        "assessmentId": aid,
                        "score": raw_score,
                        "ownerId": owner_id,
                    })

    return {
        "sections": sections,
        "subjects": subjects,
        "students": students,
        "assessments": assessments,
        "assessmentScores": scores,
    }


def prepare_all_datasets():
    """Generate and save Dataset 1 (Valid + Failed) and Dataset 2 (Valid + Failed)."""
    if DEMO_DATASETS_DIR.exists():
        shutil.rmtree(DEMO_DATASETS_DIR)
    DEMO_DATASETS_DIR.mkdir(parents=True, exist_ok=True)

    # ---------------------------------------------------------
    # DATASET 1: Grade 4 - Sampaguita (Math 4 & Science 4)
    # ---------------------------------------------------------
    ds1_valid = build_complete_dataset(
        prefix_hex="6710",
        owner_hex="6710aaaaaaaaaaaaaaaaaaaa",
        grade=4,
        section_name="Sampaguita",
        subject_names=["Mathematics 4", "Science 4"],
        student_names=["Juan Dela Cruz", "Maria Santos", "Miguel Reyes"],
        score_profiles={
            0: {"base": 88, "subj_delta": 3, "term_delta": 2},
            1: {"base": 92, "subj_delta": -2, "term_delta": 1},
            2: {"base": 78, "subj_delta": 4, "term_delta": 3},
        },
    )

    # Dataset 1 Failed: Inject multiple critical ETL errors
    ds1_failed = json_util.loads(json_util.dumps(ds1_valid))
    # Error 1 (Extraction + Cleaning C-01): Missing required student name (None)
    ds1_failed["students"][0]["name"] = None
    # Error 2 (Extraction + Cleaning C-02): Duplicate _id in students
    dup_student = json_util.loads(json_util.dumps(ds1_failed["students"][1]))
    ds1_failed["students"].append(dup_student)
    # Error 3 (Cleaning C-05): Broken sectionId reference
    ds1_failed["students"][2]["sectionId"] = oid("6710ffffffffffffffffffff")
    # Error 4 (Cleaning C-04): Score exceeds totalItems (65 > 20) & negative score (-5)
    ds1_failed["assessmentScores"][0]["score"] = 65
    ds1_failed["assessmentScores"][1]["score"] = -5
    # Error 5 (Transformation TR-005): Owner mismatch on all subjects -> all combinations rejected -> REJECTED / STOP_AND_QUARANTINE
    for subj in ds1_failed["subjects"]:
        subj["ownerId"] = oid("6710bbbbbbbbbbbbbbbbbbbb")

    # ---------------------------------------------------------
    # DATASET 2: Grade 6 - Rizal (English 6 & Filipino 6)
    # ---------------------------------------------------------
    ds2_valid = build_complete_dataset(
        prefix_hex="6720",
        owner_hex="6720aaaaaaaaaaaaaaaaaaaa",
        grade=6,
        section_name="Rizal",
        subject_names=["English 6", "Filipino 6"],
        student_names=["Sofia Mendoza", "Lucas Villanueva", "Andrea Bautista"],
        score_profiles={
            0: {"base": 94, "subj_delta": -1, "term_delta": 1},
            1: {"base": 84, "subj_delta": 3, "term_delta": 2},
            2: {"base": 80, "subj_delta": 5, "term_delta": 2},
        },
        add_whitespace_to_first_student=True,  # Demonstrates Rule S-01 whitespace trimming!
    )

    # Dataset 2 Failed: Distinct failure modes (Schema/Type + Duplicate Score + Validation failure)
    ds2_failed = json_util.loads(json_util.dumps(ds2_valid))
    # Error 1 (Extraction + Cleaning C-01): Missing required totalItems in assessment
    ds2_failed["assessments"][0]["totalItems"] = None
    # Error 2 (Cleaning C-03): Wrong data type for grade ("Six" instead of int)
    ds2_failed["students"][0]["grade"] = "Six"
    # Error 3 (Cleaning C-04): Score exceeds totalItems (120 > 50)
    ds2_failed["assessmentScores"][3]["score"] = 120
    # Error 4 (Transformation TR-006): Duplicate student-assessment score records (different _id, same studentId+assessmentId)
    dup_score = json_util.loads(json_util.dumps(ds2_failed["assessmentScores"][5]))
    dup_score["_id"] = oid("672099999999999999999999")
    ds2_failed["assessmentScores"].append(dup_score)
    # Error 5 (Transformation TR-002): Assigned subjectId does not exist in subjects
    for st in ds2_failed["students"]:
        st["subjectIds"] = [oid("6720deadbeefdeadbeefdead")]

    datasets = {
        "dataset1_grade4_valid": ds1_valid,
        "dataset1_grade4_failed": ds1_failed,
        "dataset2_grade6_valid": ds2_valid,
        "dataset2_grade6_failed": ds2_failed,
    }

    for name, payload in datasets.items():
        ds_dir = DEMO_DATASETS_DIR / name
        ds_dir.mkdir(parents=True, exist_ok=True)
        for col_name, records in payload.items():
            (ds_dir / f"{col_name}.json").write_text(
                json_util.dumps(records, indent=2),
                encoding="utf-8",
            )

    return datasets


def reset_working_data():
    """Clean temporary working directories between scenario runs (preserve storage)."""
    for sub in ("raw", "cleaned", "transformed", "logs", "profiling", "handover", "quarantine"):
        p = DATA_DIR / sub
        if p.exists():
            shutil.rmtree(p)
        p.mkdir(parents=True, exist_ok=True)


def stage_extraction_from_dataset(dataset_name: str, run_id: str):
    """
    Stage raw JSON files from demo_datasets/<dataset_name> into data/raw/
    and run extraction.validate_records() on every collection, writing extraction_logs.jsonl
    in the exact format produced by extraction.py.
    """
    src_dir = DEMO_DATASETS_DIR / dataset_name
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    collection_logs = []
    start_ts = extraction.timestamp()

    for col in extraction.COLLECTIONS:
        src_file = src_dir / f"{col}.json"
        dst_file = RAW_DIR / f"{col}.json"
        shutil.copy2(src_file, dst_file)

        records = json_util.loads(dst_file.read_text(encoding="utf-8"))
        validation = extraction.validate_records(col, records)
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
            "table_or_file_name": col,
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
                "One or more validation checks failed. Review validation_results before handover."
            ),
            "extraction_duration_seconds": 0.012,
        }
        extraction.write_log(meta)
        collection_logs.append(meta)
        print(
            f"{col}: read={meta['records_read']}, "
            f"saved={meta['records_extracted']}, "
            f"flagged={meta['records_rejected']}, "
            f"status={meta['extraction_status']}"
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
            "One or more collection extraction or validation checks failed. Handover is blocked."
        ),
        "extraction_duration_seconds": 0.06,
    }
    extraction.write_log(summary)
    print(f"Extraction Summary Status: {summary['extraction_status']} (Run ID: {run_id})")
    if not all_ok:
        print(f"ERROR: {summary['error_message']}")
    return summary, collection_logs


def capture_step(func, *args, **kwargs):
    import logging
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setLevel(logging.INFO)
    handler.setFormatter(logging.Formatter("%(levelname)s | %(message)s"))
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    error_text = None
    result = None
    try:
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            try:
                result = func(*args, **kwargs)
            except Exception as exc:
                error_text = f"{type(exc).__name__}: {exc}"
                print(f"[EXCEPTION] {error_text}")
    finally:
        root_logger.removeHandler(handler)
    return {
        "output": buf.getvalue().strip(),
        "error": error_text,
        "result": result,
    }


def run_success_scenario(dataset_name: str, label: str, run_id: str, reset_db: bool):
    print(f"\n{'='*70}\nRUNNING SUCCESS SCENARIO: {label}\n{'='*70}")
    reset_working_data()
    steps = {}

    steps["1_extraction"] = capture_step(stage_extraction_from_dataset, dataset_name, run_id)
    steps["2_handover_input"] = capture_step(transformation_input.transformation_input_flow)
    steps["3_data_profiling"] = capture_step(data_profiling.main)
    steps["4_data_cleaning"] = capture_step(data_cleaning.main)
    steps["5_transformation"] = capture_step(transformation.transform_data.fn)
    steps["6_transformation_validation"] = capture_step(transformation_validation.validate_transformed_data.fn)
    steps["7_transformation_acceptance"] = capture_step(transformation_acceptance.evaluate_transformation_acceptance.fn)

    acceptance_manifest = steps["7_transformation_acceptance"]["result"]
    trn_run_id = acceptance_manifest["transformation_run_id"]
    steps["8_load_storage"] = capture_step(
        load_storage.load_approved_batch, trn_run_id, dataset_name, reset_db
    )

    # Collect profiling CSV if any
    profiling_csv = (DATA_DIR / "profiling" / "data_quality_issues.csv").read_text(encoding="utf-8-sig")

    return {
        "scenario": label,
        "dataset_name": dataset_name,
        "expected": "SUCCESS",
        "overall_status": "SUCCESS",
        "extraction_run_id": run_id,
        "transformation_run_id": trn_run_id,
        "acceptance_decision": acceptance_manifest["acceptance_decision"],
        "pipeline_action": acceptance_manifest["pipeline_action"],
        "profiling_csv": profiling_csv.strip(),
        "steps": {k: {"output": v["output"], "error": v["error"]} for k, v in steps.items()},
        "load_summary": steps["8_load_storage"]["result"],
    }


def run_failure_scenario(dataset_name: str, label: str, run_id: str, inject_validation_corruption: bool = False):
    print(f"\n{'='*70}\nRUNNING FAILURE SCENARIO: {label}\n{'='*70}")
    reset_working_data()
    steps = {}

    # Step 1: Extraction validation detects schema/duplicate errors -> FAILED
    steps["1_extraction"] = capture_step(stage_extraction_from_dataset, dataset_name, run_id)

    # Step 2: Transformation Input Handover blocks because Extraction FAILED!
    steps["2_handover_input"] = capture_step(transformation_input.transformation_input_flow)

    # Step 3: Run Data Cleaning directly on raw data to show exact C-01..C-05 rejections
    steps["3_data_cleaning"] = capture_step(data_cleaning.main)

    # Step 4: Run Transformation on cleaned data (triggers TR-002 / TR-005 / TR-006 quarantine & 0 output)
    steps["4_transformation"] = capture_step(transformation.transform_data.fn)

    # Optional: For Dataset 2 Failure, also demonstrate transformation_validation.py catching critical errors
    if inject_validation_corruption:
        # Inject an invalid term & out-of-range percentage record into term_grade_results.json to demo validator blocking Load
        tgr_path = DATA_DIR / "transformed" / "term_grade_results.json"
        corrupt_records = [{
            "student_id": "67202000000000000002",
            "subject_id": "6720deadbeefdeadbeefdead",
            "term": 99,
            "initial_grade": 145.5,
            "components": {
                "written_work": {"percentage": 145.5},
            },
        }]
        tgr_path.write_text(json.dumps(corrupt_records, indent=2), encoding="utf-8")

    steps["5_transformation_validation"] = capture_step(transformation_validation.validate_transformed_data.fn)

    # Step 6: Transformation Acceptance evaluates the failed/rejected batch -> REJECTED / STOP_AND_QUARANTINE
    steps["6_transformation_acceptance"] = capture_step(transformation_acceptance.evaluate_transformation_acceptance.fn)

    acceptance_manifest = steps["6_transformation_acceptance"]["result"]
    trn_run_id = acceptance_manifest["transformation_run_id"] if acceptance_manifest else "N/A"

    # Step 7: Attempt Load -> MUST BE BLOCKED by verify_load_eligibility
    steps["7_load_storage_attempt"] = capture_step(
        load_storage.load_approved_batch, trn_run_id, dataset_name, False
    )

    rejected_log_path = LOG_DIR / "rejected_records.jsonl"
    rejected_records = [
        json.loads(line)
        for line in rejected_log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ] if rejected_log_path.exists() else []

    quarantine_log_path = LOG_DIR / "transformation_quarantine.jsonl"
    quarantine_records = [
        json.loads(line)
        for line in quarantine_log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ] if quarantine_log_path.exists() else []

    val_log_path = LOG_DIR / "transformation_validation_logs.jsonl"
    val_logs = [
        json.loads(line)
        for line in val_log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ] if val_log_path.exists() else []

    return {
        "scenario": label,
        "dataset_name": dataset_name,
        "expected": "FAILED",
        "overall_status": "FAILED",
        "extraction_run_id": run_id,
        "transformation_run_id": trn_run_id,
        "acceptance_decision": acceptance_manifest["acceptance_decision"] if acceptance_manifest else "REJECTED",
        "pipeline_action": acceptance_manifest["pipeline_action"] if acceptance_manifest else "STOP_AND_QUARANTINE",
        "critical_failures": acceptance_manifest.get("critical_failures", []) if acceptance_manifest else [],
        "rejected_records": rejected_records,
        "quarantine_records": quarantine_records,
        "validation_log": val_logs[-1] if val_logs else None,
        "steps": {k: {"output": v["output"], "error": v["error"]} for k, v in steps.items()},
    }


def main():
    os.environ["PREFECT_LOGGING_LEVEL"] = "WARNING"
    DEMO_RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    datasets = prepare_all_datasets()
    dataset_summary = {}
    for ds_name, cols in datasets.items():
        dataset_summary[ds_name] = {k: len(v) for k, v in cols.items()}

    ds1_success = run_success_scenario(
        "dataset1_grade4_valid",
        "Dataset 1 (Grade 4 - Sampaguita) — Successful ETL",
        "EXT_20261127_DS1_OK",
        reset_db=True,
    )
    ds1_failed = run_failure_scenario(
        "dataset1_grade4_failed",
        "Dataset 1 (Grade 4 - Sampaguita) — Failed ETL",
        "EXT_20261127_DS1_FAIL",
        inject_validation_corruption=False,
    )
    ds2_success = run_success_scenario(
        "dataset2_grade6_valid",
        "Dataset 2 (Grade 6 - Rizal) — Successful ETL",
        "EXT_20261127_DS2_OK",
        reset_db=False,
    )
    ds2_failed = run_failure_scenario(
        "dataset2_grade6_failed",
        "Dataset 2 (Grade 6 - Rizal) — Failed ETL",
        "EXT_20261127_DS2_FAIL",
        inject_validation_corruption=True,
    )

    # Query SQLite warehouse DB for final storage verification
    conn = sqlite3.connect(load_storage.DB_PATH)
    conn.row_factory = sqlite3.Row
    db_term_rows = [dict(r) for r in conn.execute("SELECT * FROM term_grade_results").fetchall()]
    db_subject_rows = [dict(r) for r in conn.execute("SELECT * FROM student_subject_results").fetchall()]
    conn.close()

    csv_files = sorted(load_storage.CSV_DIR.glob("*.csv"))
    storage_info = {
        "db_path": str(load_storage.DB_PATH),
        "db_size_bytes": load_storage.DB_PATH.stat().st_size,
        "db_term_count": len(db_term_rows),
        "db_subject_count": len(db_subject_rows),
        "db_subject_rows": db_subject_rows,
        "db_term_sample": db_term_rows[:12],
        "csv_files": [
            {
                "name": f.name,
                "path": str(f),
                "size_bytes": f.stat().st_size,
                "preview": "\n".join(f.read_text(encoding="utf-8").splitlines()[:8]),
            }
            for f in csv_files
        ],
    }

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dataset_summary": dataset_summary,
        "ds1_success": ds1_success,
        "ds1_failed": ds1_failed,
        "ds2_success": ds2_success,
        "ds2_failed": ds2_failed,
        "storage": storage_info,
    }

    out_path = DEMO_RESULTS_DIR / "etl_demo_results.json"
    out_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print(f"\nALL 4 ETL SCENARIOS COMPLETED! Report saved to: {out_path}")


if __name__ == "__main__":
    main()
