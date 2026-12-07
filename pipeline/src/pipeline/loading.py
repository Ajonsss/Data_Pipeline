"""EduLITE Stage 3: approved Transformation handover -> SQLite reporting warehouse.

This is a bounded, batch-only loader. It never fetches source collections,
cleans source values, or recalculates grades. It flattens the already-computed
term-grade components into target columns (a schema-mapping operation only).

Run after Transformation Acceptance:
    uv run python src/pipeline/loading.py --run-id TRN_...
    uv run python src/pipeline/loading.py --run-id TRN_... --approve-warnings \
        --reviewer "ETL Developer" --remarks "Verified pending grade fields"

Default database: data/warehouse/edulite_analytics.sqlite
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import sqlite3
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


def _fallback_decorator(*d_args, **d_kwargs):
    def wrap(func):
        func.fn = func
        return func
    if len(d_args) == 1 and callable(d_args[0]) and not d_kwargs:
        return wrap(d_args[0])
    return wrap


if os.getenv("EDULITE_DISABLE_PREFECT", "").lower() in ("1", "true", "yes"):
    flow = _fallback_decorator
else:
    try:
        from prefect import flow
    except ImportError:
        flow = _fallback_decorator

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
LOG_DIR = DATA_DIR / "logs"
APPROVED_DIR = DATA_DIR / "handover" / "approved"
DEFAULT_TARGET_DB = DATA_DIR / "warehouse" / "edulite_analytics.sqlite"
LOAD_LOG = LOG_DIR / "loading_logs.jsonl"
REJECTED_LOG = LOG_DIR / "loading_rejected_records.jsonl"
NOTIFICATION_LOG = LOG_DIR / "loading_notifications.jsonl"
CODE_VERSION = "1.0.0"
TARGET_TABLE = "fact_term_grades"
SOURCE_FILES = {
    "term_grade_results.json",
    "student_subject_results.json",
    "excluded_records.json",
}
TARGET_COLUMNS = (
    "student_id", "student_name", "grade_level", "section_id", "section_name",
    "subject_id", "subject_name", "term", "status",
    "written_work_percentage", "performance_task_percentage",
    "summative_test_percentage", "initial_grade", "term_grade",
    "term_grade_status", "batch_id",
)
REQUIRED_FIELDS = ("student_id", "subject_id", "section_id", "grade_level", "term", "batch_id")
VALID_TERMS = (1, 2, 3)

# In SQLite, these real constraints are also checked by table DDL.
SCHEMA = """
CREATE TABLE IF NOT EXISTS dim_sections (
    section_id TEXT PRIMARY KEY NOT NULL,
    section_name TEXT
);
CREATE TABLE IF NOT EXISTS dim_subjects (
    subject_id TEXT PRIMARY KEY NOT NULL,
    subject_name TEXT
);
CREATE TABLE IF NOT EXISTS dim_students (
    student_id TEXT PRIMARY KEY NOT NULL,
    student_name TEXT,
    grade_level INTEGER NOT NULL CHECK (typeof(grade_level) = 'integer' AND grade_level > 0),
    section_id TEXT NOT NULL REFERENCES dim_sections(section_id)
);
CREATE TABLE IF NOT EXISTS fact_term_grades (
    student_id TEXT NOT NULL REFERENCES dim_students(student_id),
    student_name TEXT,
    grade_level INTEGER NOT NULL CHECK (typeof(grade_level) = 'integer' AND grade_level > 0),
    section_id TEXT NOT NULL REFERENCES dim_sections(section_id),
    section_name TEXT,
    subject_id TEXT NOT NULL REFERENCES dim_subjects(subject_id),
    subject_name TEXT,
    term INTEGER NOT NULL CHECK (term IN (1,2,3) AND typeof(term) = 'integer'),
    status TEXT NOT NULL CHECK (status IN ('COMPLETE','INCOMPLETE')),
    written_work_percentage REAL CHECK (written_work_percentage IS NULL OR written_work_percentage BETWEEN 0 AND 100),
    performance_task_percentage REAL CHECK (performance_task_percentage IS NULL OR performance_task_percentage BETWEEN 0 AND 100),
    summative_test_percentage REAL CHECK (summative_test_percentage IS NULL OR summative_test_percentage BETWEEN 0 AND 100),
    initial_grade REAL CHECK (initial_grade IS NULL OR initial_grade BETWEEN 0 AND 100),
    term_grade INTEGER CHECK (term_grade IS NULL OR (typeof(term_grade) = 'integer' AND term_grade BETWEEN 0 AND 100)),
    term_grade_status TEXT NOT NULL CHECK (term_grade_status IN ('COMPLETE','INCOMPLETE','AWAITING_TRANSMUTATION')),
    batch_id TEXT NOT NULL,
    is_current INTEGER NOT NULL DEFAULT 1 CHECK (is_current IN (0,1)),
    PRIMARY KEY (student_id, subject_id, term)
);
CREATE INDEX IF NOT EXISTS idx_fact_term_grades_batch ON fact_term_grades(batch_id);
CREATE INDEX IF NOT EXISTS idx_fact_term_grades_subject ON fact_term_grades(subject_id);
CREATE TABLE IF NOT EXISTS load_batches (
    batch_id TEXT PRIMARY KEY NOT NULL,
    load_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    parent_extraction_run_id TEXT,
    batch_window TEXT,
    load_type TEXT NOT NULL,
    target_table TEXT NOT NULL,
    start_time TEXT NOT NULL,
    end_time TEXT NOT NULL,
    status TEXT NOT NULL,
    records_received INTEGER NOT NULL,
    records_inserted INTEGER NOT NULL,
    records_updated INTEGER NOT NULL,
    records_rejected INTEGER NOT NULL,
    validation_results TEXT NOT NULL,
    duration_seconds REAL NOT NULL,
    code_version TEXT NOT NULL,
    reviewer TEXT,
    remarks TEXT,
    error_message TEXT
);
"""
EXPECTED_COLUMNS = {
    "dim_sections": {"section_id", "section_name"},
    "dim_subjects": {"subject_id", "subject_name"},
    "dim_students": {"student_id", "student_name", "grade_level", "section_id"},
    "fact_term_grades": set(TARGET_COLUMNS) | {"is_current"},
    "load_batches": {
        "batch_id", "load_run_id", "transformation_run_id", "parent_extraction_run_id",
        "batch_window", "load_type", "target_table", "start_time", "end_time", "status",
        "records_received", "records_inserted", "records_updated", "records_rejected",
        "validation_results", "duration_seconds", "code_version", "reviewer",
        "remarks", "error_message",
    },
}


class LoadError(RuntimeError):
    """A critical loading or reconciliation failure."""


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def append_jsonl(path: Path, entry: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")


def record_primary_key(record: dict[str, Any]) -> tuple[Any, Any, Any]:
    return (record.get("student_id"), record.get("subject_id"), record.get("term"))


def prepare_records_for_loading(
    transformed_records: Iterable[dict[str, Any]], batch_id: str | None = None
) -> list[dict[str, Any]]:
    """Map computed nested percentages to target columns; do not clean or grade."""
    if transformed_records is None:
        raise ValueError("Transformed records cannot be None")
    prepared = []
    for index, row in enumerate(transformed_records):
        if not isinstance(row, dict):
            raise LoadError(f"Term result #{index} is not an object")
        parts = row.get("components")
        if not isinstance(parts, dict):
            raise LoadError(f"Term result #{index} has no grading components object")
        ww = parts.get("written_work")
        pt = parts.get("performance_task")
        summative = parts.get("summative_test")
        if not all(isinstance(value, dict) for value in (ww, pt, summative)):
            raise LoadError(f"Term result #{index} has invalid grading components")
        values = dict(row)
        values["written_work_percentage"] = ww.get("percentage")
        values["performance_task_percentage"] = pt.get("percentage")
        values["summative_test_percentage"] = summative.get("component_percentage")
        values["batch_id"] = batch_id
        prepared.append({name: values.get(name) for name in TARGET_COLUMNS})
    return prepared


def _present_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip()) and value == value.strip()


def _valid_percentage(value: Any) -> bool:
    return value is None or (
        isinstance(value, (int, float)) and not isinstance(value, bool)
        and math.isfinite(value) and 0 <= value <= 100
    )


def validate_data_integrity(
    records: list[dict[str, Any]],
    valid_student_ids: set[str] | None = None,
    valid_subject_ids: set[str] | None = None,
    valid_section_ids: set[str] | None = None,
) -> dict[str, Any]:
    """Strict pre-load checks. Invalid rows stop the *entire* load batch."""
    seen: set[tuple[Any, Any, Any]] = set()
    students: dict[str, tuple[Any, Any, Any]] = {}
    sections: dict[str, Any] = {}
    subjects: dict[str, Any] = {}
    errors: list[str] = []
    rejected: list[dict[str, Any]] = []
    warnings: list[str] = []
    valid_rows: list[dict[str, Any]] = []
    for index, row in enumerate(records):
        issues = []
        for field in REQUIRED_FIELDS:
            value = row.get(field)
            if value is None or (isinstance(value, str) and not value.strip()):
                issues.append(f"Required value missing: {field}")
        for field in ("student_id", "section_id", "subject_id", "batch_id"):
            if row.get(field) is not None and not _present_string(row[field]):
                issues.append(f"Invalid identifier or batch ID format: {field}")
        if type(row.get("grade_level")) is not int or row["grade_level"] <= 0:
            issues.append("grade_level must be a positive integer")
        if type(row.get("term")) is not int or row["term"] not in VALID_TERMS:
            issues.append("term must be integer 1, 2 or 3")
        for field in ("written_work_percentage", "performance_task_percentage", "summative_test_percentage", "initial_grade"):
            if not _valid_percentage(row.get(field)):
                issues.append(f"{field} must be null or between 0 and 100")
        term_grade = row.get("term_grade")
        if term_grade is not None and (
            type(term_grade) is not int or not 0 <= term_grade <= 100
        ):
            issues.append("term_grade must be null or an integer between 0 and 100")
        if row.get("status") not in ("COMPLETE", "INCOMPLETE"):
            issues.append("Invalid term status")
        if row.get("term_grade_status") not in (
            "COMPLETE", "INCOMPLETE", "AWAITING_TRANSMUTATION"
        ):
            issues.append("Invalid term grade status")
        if row.get("term_grade_status") == "COMPLETE" and term_grade is None:
            issues.append("A COMPLETE term grade cannot be null")
        if row.get("term_grade_status") != "COMPLETE" and term_grade is not None:
            issues.append("An incomplete/pending term grade cannot have a value")
        if row.get("status") == "COMPLETE" and row.get("initial_grade") is None:
            issues.append("A COMPLETE term must have an initial grade")
        if row.get("status") == "INCOMPLETE" and row.get("initial_grade") is not None:
            issues.append("An INCOMPLETE term cannot have an initial grade")
        key = record_primary_key(row)
        if all(value is not None for value in key):
            if key in seen:
                issues.append("Duplicate student-subject-term primary key")
            seen.add(key)
        student_id = row.get("student_id")
        section_id = row.get("section_id")
        subject_id = row.get("subject_id")
        if valid_student_ids is not None and isinstance(student_id, str) and student_id not in valid_student_ids:
            issues.append(f"Invalid foreign key reference: student_id '{student_id}'")
        if valid_section_ids is not None and isinstance(section_id, str) and section_id not in valid_section_ids:
            issues.append(f"Invalid foreign key reference: section_id '{section_id}'")
        if valid_subject_ids is not None and isinstance(subject_id, str) and subject_id not in valid_subject_ids:
            issues.append(f"Invalid foreign key reference: subject_id '{subject_id}'")
        if isinstance(student_id, str):
            identity = (row.get("student_name"), row.get("grade_level"), section_id)
            if student_id in students and students[student_id] != identity:
                issues.append("Conflicting student dimension values in same batch")
            else:
                students[student_id] = identity
        if isinstance(section_id, str):
            if section_id in sections and sections[section_id] != row.get("section_name"):
                issues.append("Conflicting section names in same batch")
            else:
                sections[section_id] = row.get("section_name")
        if isinstance(subject_id, str):
            if subject_id in subjects and subjects[subject_id] != row.get("subject_name"):
                issues.append("Conflicting subject names in same batch")
            else:
                subjects[subject_id] = row.get("subject_name")
        # Missing term grades may appear in approved/manual-approved data; do not invent them.
        if term_grade is None:
            warnings.append(f"Term result #{index} has no official term grade")
        if any(row.get(f) is None for f in ("student_name", "section_name", "subject_name")):
            warnings.append(f"Term result #{index} has optional missing descriptive name(s)")
        if issues:
            errors.extend(f"Record {index}: {message}" for message in issues)
            rejected.append({"record_index": index, "key": key, "reasons": issues})
        else:
            valid_rows.append(row)
    return {
        "valid": bool(records) and not errors,
        "errors": errors or (["No term-grade records to load"] if not records else []),
        "invalid_records": rejected,
        "warnings": warnings,
        "eligible_records": records if not errors else [],
        "valid_records": valid_rows,
    }


def validate_existing_records(
    prepared_records: list[dict[str, Any]],
    db_connection: Any,
) -> dict[str, list[dict[str, Any]]]:
    """Identify records already present in a target DB response and exclude them."""
    existing_keys = set(db_connection.fetch_existing_keys())
    existing_records: list[dict[str, Any]] = []
    eligible_records: list[dict[str, Any]] = []
    for rec in prepared_records:
        if record_primary_key(rec) in existing_keys:
            existing_records.append(rec)
        else:
            eligible_records.append(rec)
    return {
        "existing_records": existing_records,
        "eligible_records": eligible_records,
    }


def identify_new_records(
    prepared_records: list[dict[str, Any]],
    db_connection: Any,
) -> list[dict[str, Any]]:
    """Return only new records not present in the target DB response."""
    return validate_existing_records(prepared_records, db_connection)["eligible_records"]


def validate_records_for_loading(
    transformed_records: Iterable[dict[str, Any]],
    batch_id: str | None = None,
    valid_student_ids: set[str] | None = None,
    valid_subject_ids: set[str] | None = None,
    valid_section_ids: set[str] | None = None,
) -> dict[str, Any]:
    """Prepare and run full pre-load integrity validation on transformed records."""
    prepared = prepare_records_for_loading(transformed_records, batch_id=batch_id)
    return validate_data_integrity(
        prepared,
        valid_student_ids=valid_student_ids,
        valid_subject_ids=valid_subject_ids,
        valid_section_ids=valid_section_ids,
    )


def execute_database_load(
    db_connection: Any,
    records: list[dict[str, Any]],
) -> dict[str, Any]:
    """Insert records via a DB connection interface; commit on success or rollback on error."""
    if not records:
        return {
            "status": "SUCCESS",
            "records_inserted": 0,
            "rolled_back": False,
            "error_type": None,
            "error_message": None,
        }
    try:
        db_connection.insert_records(records)
        db_connection.commit()
        return {
            "status": "SUCCESS",
            "records_inserted": len(records),
            "rolled_back": False,
            "error_type": None,
            "error_message": None,
        }
    except Exception as exc:
        rolled_back = False
        if hasattr(db_connection, "rollback") and callable(db_connection.rollback):
            db_connection.rollback()
            rolled_back = True
        return {
            "status": "FAILED",
            "records_inserted": 0,
            "rolled_back": rolled_back,
            "error_type": type(exc).__name__,
            "error_message": f"Database insertion failed: {exc}",
        }


def handle_database_connection(
    db_connector: Any,
    records: list[dict[str, Any]],
) -> dict[str, Any]:
    """Open a DB connection via `db_connector` and load; on connection error never insert."""
    try:
        db_connection = db_connector()
    except Exception as exc:
        return {
            "status": "FAILED",
            "error_type": "CONNECTION_ERROR",
            "error_message": f"Database connection failed: {exc}",
            "records_inserted": 0,
            "rolled_back": False,
        }
    return execute_database_load(db_connection, records)


def _load_acceptance_verifier():
    """Use the existing Transformation Acceptance gate (not a recreated decision)."""
    if __package__:
        from .transformation_acceptance import verify_load_eligibility
    else:
        from transformation_acceptance import verify_load_eligibility
    return verify_load_eligibility


def _resolve_handover_file(raw_path: str) -> Path:
    """Resolve either a project-relative handover path or a legacy absolute path."""
    path = Path(raw_path)
    if not path.is_absolute():
        return (PROJECT_ROOT / path).resolve()
    return path.resolve()


def _iter_approved_manifests() -> list[tuple[Path, dict[str, Any]]]:
    """Return readable APPROVED handover manifests from APPROVED_DIR."""
    if not APPROVED_DIR.is_dir():
        return []
    manifests: list[tuple[Path, dict[str, Any]]] = []
    for manifest_path in sorted(APPROVED_DIR.glob("*.json")):
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if (
            isinstance(data, dict)
            and data.get("acceptance_decision") == "APPROVED"
            and data.get("pipeline_action") == "PROCEED_TO_LOAD"
            and _present_string(data.get("transformation_run_id"))
        ):
            manifests.append((manifest_path, data))
    return manifests


def find_latest_approved_run_id() -> str:
    """Find the newest APPROVED Transformation run ID in data/handover/approved/."""
    manifests = _iter_approved_manifests()
    if not manifests:
        raise LoadError(f"No approved Transformation handover manifests found in {APPROVED_DIR}")
    _, latest = max(
        manifests,
        key=lambda pair: (str(pair[1].get("decision_timestamp") or ""), pair[0].stat().st_mtime),
    )
    return latest["transformation_run_id"]


def find_approved_run_id_by_batch_id(batch_id: str) -> str:
    """Resolve the APPROVED Transformation run ID matching a given batch_id."""
    if not _present_string(batch_id):
        raise LoadError("A valid batch ID is required")
    matches = [
        data["transformation_run_id"]
        for _, data in _iter_approved_manifests()
        if data.get("batch_id") == batch_id
    ]
    if not matches:
        raise LoadError(f"No approved Transformation handover found for batch_id '{batch_id}'")
    if len(matches) > 1:
        raise LoadError(f"Multiple approved handovers found for batch_id '{batch_id}': {matches}")
    return matches[0]


def load_approved_handover(
    run_id: str, expected_batch_id: str | None = None
) -> tuple[dict, dict[str, list], dict[str, str]]:
    """Read exactly the three preserved files named in the approved manifest."""
    if not _present_string(run_id) or Path(run_id).name != run_id:
        raise LoadError("A valid Transformation run ID is required")
    manifest = _load_acceptance_verifier()(run_id)
    if manifest.get("transformation_run_id") != run_id:
        raise LoadError("Approved handover Transformation run ID mismatch")
    batch_id = manifest.get("batch_id")
    if not _present_string(batch_id):
        raise LoadError("Approved handover has no valid batch ID")
    if expected_batch_id is not None and batch_id != expected_batch_id:
        raise LoadError(
            f"Approved handover batch_id mismatch: expected '{expected_batch_id}', found '{batch_id}'"
        )
    if manifest.get("acceptance_decision") != "APPROVED" or manifest.get("pipeline_action") != "PROCEED_TO_LOAD":
        raise LoadError("Handover is not APPROVED for Load")
    actual = {entry.get("filename"): entry for entry in manifest["output_files"]}
    if set(actual) != SOURCE_FILES or len(manifest["output_files"]) != len(SOURCE_FILES):
        raise LoadError("Approved handover must reference exactly three transformed outputs")
    accepted_root = (APPROVED_DIR / run_id / "outputs").resolve()
    loaded: dict[str, list] = {}
    hashes = {}
    for name in sorted(SOURCE_FILES):
        path = _resolve_handover_file(actual[name]["path"])
        # Prevent a manifest from directing Loading back to mutable source/output folders.
        if path.parent != accepted_root or path.name != name:
            raise LoadError(f"Unsafe or unexpected approved handover path for {name}")
        raw = path.read_bytes()
        hashes[name] = hashlib.sha256(raw).hexdigest()
        content = json.loads(raw.decode("utf-8"))
        if not isinstance(content, list) or not all(isinstance(row, dict) for row in content):
            raise LoadError(f"Approved {name} is not a list of records")
        expected = manifest.get("output_file_checks", {}).get(name, {}).get("record_count")
        if type(expected) is not int or expected != len(content):
            raise LoadError(f"Approved handover count mismatch: {name}")
        loaded[name] = content
    expected_terms = manifest.get("record_counts", {}).get("records_output")
    if type(expected_terms) is not int or expected_terms != len(loaded["term_grade_results.json"]):
        raise LoadError("Transformation term output count does not match the handover")
    if any(not str(item.get("reason", "")).strip() for item in loaded["excluded_records.json"]):
        raise LoadError("Excluded-record explanation is missing in approved handover")
    # Reconcile student-subject groups, without altering any grades.
    expected_pairs = {
        (row.get("student_id"), row.get("subject_id"))
        for row in loaded["term_grade_results.json"]
    }
    actual_pairs = {
        (row.get("student_id"), row.get("subject_id"))
        for row in loaded["student_subject_results.json"]
    }
    if expected_pairs != actual_pairs or len(actual_pairs) != len(loaded["student_subject_results.json"]):
        raise LoadError("Handover student-subject/term results do not reconcile")
    return manifest, loaded, hashes


def connect_to_target_db(db_path: Path) -> sqlite3.Connection:
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(db_path), timeout=15, isolation_level=None)
    connection.execute("PRAGMA foreign_keys=ON")
    return connection


def initialize_and_check_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    expected_types = {
        "dim_sections": {"section_id": "TEXT", "section_name": "TEXT"},
        "dim_subjects": {"subject_id": "TEXT", "subject_name": "TEXT"},
        "dim_students": {"student_id": "TEXT", "student_name": "TEXT", "grade_level": "INTEGER", "section_id": "TEXT"},
        "fact_term_grades": {**{
            field: "TEXT" for field in (
                "student_id", "student_name", "section_id", "section_name", "subject_id",
                "subject_name", "status", "term_grade_status", "batch_id")},
            **{field: "REAL" for field in (
                "written_work_percentage", "performance_task_percentage",
                "summative_test_percentage", "initial_grade")},
            "grade_level": "INTEGER", "term": "INTEGER", "term_grade": "INTEGER", "is_current": "INTEGER"},
        "load_batches": {**{field: "TEXT" for field in (
            "batch_id", "load_run_id", "transformation_run_id", "parent_extraction_run_id",
            "batch_window", "load_type", "target_table", "start_time", "end_time",
            "status", "validation_results", "code_version", "reviewer", "remarks", "error_message")},
            **{field: "INTEGER" for field in (
                "records_received", "records_inserted", "records_updated", "records_rejected")},
            "duration_seconds": "REAL"},
    }
    for table, required in EXPECTED_COLUMNS.items():
        fields = {row[1]: row for row in conn.execute(f"PRAGMA table_info({table})")}
        if set(fields) != required or any(
            fields[name][2].upper() != declared_type
            for name, declared_type in expected_types[table].items()
        ):
            raise LoadError(f"Target table {table} does not match the expected Load contract")
    for table, key in (
        ("dim_sections", ["section_id"]), ("dim_subjects", ["subject_id"]),
        ("dim_students", ["student_id"]),
        ("fact_term_grades", ["student_id", "subject_id", "term"]),
        ("load_batches", ["batch_id"]),
    ):
        pk = sorted((row[5], row[1]) for row in conn.execute(f"PRAGMA table_info({table})") if row[5])
        if [name for _, name in pk] != key:
            raise LoadError(f"Target {table} has the wrong primary key")
    expected_fks = {
        "dim_students": {("section_id", "dim_sections", "section_id")},
        "fact_term_grades": {
            ("student_id", "dim_students", "student_id"),
            ("subject_id", "dim_subjects", "subject_id"),
            ("section_id", "dim_sections", "section_id"),
        },
    }
    for table, required in expected_fks.items():
        found = {(row[3], row[2], row[4]) for row in conn.execute(f"PRAGMA foreign_key_list({table})")}
        if not required.issubset(found):
            raise LoadError(f"Target {table} lacks required foreign-key constraints")
    foreign_keys_on = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    if foreign_keys_on != 1:
        raise LoadError("Target database foreign-key enforcement is disabled")
    if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise LoadError("Target database integrity check failed")


def _write_dimensions(conn: sqlite3.Connection, rows: list[dict]) -> dict[str, int]:
    sections = {r["section_id"]: r["section_name"] for r in rows}
    subjects = {r["subject_id"]: r["subject_name"] for r in rows}
    students = {r["student_id"]: (r["student_name"], r["grade_level"], r["section_id"]) for r in rows}
    for section_id, name in sections.items():
        conn.execute("""INSERT INTO dim_sections(section_id,section_name) VALUES (?,?)
                     ON CONFLICT(section_id) DO UPDATE SET section_name=excluded.section_name""",
                     (section_id, name))
    for subject_id, name in subjects.items():
        conn.execute("""INSERT INTO dim_subjects(subject_id,subject_name) VALUES (?,?)
                     ON CONFLICT(subject_id) DO UPDATE SET subject_name=excluded.subject_name""",
                     (subject_id, name))
    for student_id, (name, grade, section_id) in students.items():
        conn.execute("""INSERT INTO dim_students(student_id,student_name,grade_level,section_id) VALUES (?,?,?,?)
                     ON CONFLICT(student_id) DO UPDATE SET student_name=excluded.student_name,
                     grade_level=excluded.grade_level,section_id=excluded.section_id""",
                     (student_id, name, grade, section_id))
    return {"dim_sections": len(sections), "dim_subjects": len(subjects), "dim_students": len(students)}


def _write_facts(conn: sqlite3.Connection, rows: list[dict]) -> tuple[int, int]:
    previous = {
        (r[0], r[1], r[2])
        for r in conn.execute("SELECT student_id,subject_id,term FROM fact_term_grades")
    }
    # Full batch snapshot with incremental upsert: mark absent keys inactive.
    # No grades are recalculated and no rows are physically deleted.
    conn.execute("UPDATE fact_term_grades SET is_current=0 WHERE is_current=1")
    insert_sql = (
        f"INSERT INTO fact_term_grades({','.join(TARGET_COLUMNS)},is_current) "
        f"VALUES ({','.join('?' for _ in TARGET_COLUMNS)},1) "
        "ON CONFLICT(student_id,subject_id,term) DO UPDATE SET "
        + ",".join(f"{column}=excluded.{column}" for column in TARGET_COLUMNS if column not in ("student_id", "subject_id", "term"))
        + ",is_current=1"
    )
    conn.executemany(insert_sql, [tuple(row[name] for name in TARGET_COLUMNS) for row in rows])
    existing = sum(record_primary_key(row) in previous for row in rows)
    return len(rows) - existing, existing


def post_load_validation(conn: sqlite3.Connection, rows: list[dict], batch_id: str) -> dict[str, Any]:
    """Reconcile exact written values, aggregates, keys, and foreign keys before COMMIT."""
    cursor = conn.execute(
        f"SELECT {','.join(TARGET_COLUMNS)} FROM fact_term_grades WHERE batch_id=? AND is_current=1", (batch_id,)
    )
    actual = [dict(zip(TARGET_COLUMNS, result)) for result in cursor.fetchall()]
    if len(actual) != len(rows):
        raise LoadError(f"Target batch count mismatch: expected {len(rows)}, found {len(actual)}")
    saved = {record_primary_key(row): row for row in actual}
    if len(saved) != len(rows):
        raise LoadError("Target contains duplicate student-subject-term keys")
    for row in rows:
        db_row = saved.get(record_primary_key(row))
        if db_row is None:
            raise LoadError(f"Missing target fact key: {record_primary_key(row)}")
        for name in TARGET_COLUMNS:
            a, b = db_row[name], row[name]
            if isinstance(a, float) and isinstance(b, (float, int)):
                if not math.isclose(a, b, abs_tol=1e-8, rel_tol=0):
                    raise LoadError(f"Target fact value mismatch on {name}")
            elif a != b:
                raise LoadError(f"Target fact value mismatch on {name}")
    current_count = conn.execute("SELECT COUNT(*) FROM fact_term_grades WHERE is_current=1").fetchone()[0]
    if current_count != len(rows):
        raise LoadError("Inactive-record reconciliation failed: wrong current snapshot size")
    broken = conn.execute("PRAGMA foreign_key_check").fetchall()
    if broken:
        raise LoadError(f"Target foreign-key check failed: {broken[:3]}")
    null_required = conn.execute(
        "SELECT COUNT(*) FROM fact_term_grades WHERE batch_id=? AND "
        "(student_id IS NULL OR subject_id IS NULL OR section_id IS NULL OR grade_level IS NULL)",
        (batch_id,),
    ).fetchone()[0]
    if null_required:
        raise LoadError("Target contains nulls in required columns")
    sums = {
        name: round(math.fsum(row[name] for row in rows if row[name] is not None), 6)
        for name in ("initial_grade", "term_grade")
    }
    saved_sums = {
        name: round(math.fsum(row[name] for row in actual if row[name] is not None), 6)
        for name in ("initial_grade", "term_grade")
    }
    if sums != saved_sums:
        raise LoadError("Aggregate grade reconciliation failed")
    return {
        "status": "PASS",
        "target_batch_records": len(actual),
        "primary_key_unique": True,
        "referential_integrity": True,
        "required_values_present": True,
        "all_columns_match_handover": True,
        "current_snapshot_rows": current_count,
        "initial_grade_sum": sums["initial_grade"],
        "term_grade_sum": sums["term_grade"],
    }


def _metadata_values(meta: dict) -> tuple:
    return (
        meta["batch_id"], meta["run_id"], meta["transformation_run_id"],
        meta.get("parent_extraction_run_id"), json.dumps(meta.get("batch_window")),
        meta["load_type"], meta["table_name"], meta["start_time"], meta["end_time"],
        meta["status"], meta["records_received"], meta["records_inserted"],
        meta["records_updated"], meta["records_rejected"],
        json.dumps(meta["validation_results"], default=str), meta["duration_seconds"],
        meta["code_version"], meta.get("reviewer"), meta.get("remarks"), meta.get("error_message"),
    )


def run_loading_pipeline(
    transformation_run_id: str,
    target_database: Path | str = DEFAULT_TARGET_DB,
    *,
    approve_warnings: bool = False,
    reviewer: str | None = None,
    remarks: str | None = None,
    retries: int = 2,
    retry_wait_seconds: float = 2.0,
    expected_batch_id: str | None = None,
) -> dict[str, Any]:
    """Execute approved Load atomically; return auditable batch metadata."""
    started = time.monotonic()
    target = Path(target_database).resolve()
    meta = {
        "run_id": f"LOAD_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S_%f')}_{uuid.uuid4().hex[:6]}",
        "transformation_run_id": transformation_run_id,
        "parent_extraction_run_id": None,
        "batch_id": expected_batch_id,
        "handover_manifest": str(APPROVED_DIR / f"{transformation_run_id}.json"),
        "excluded_records_count": 0,
        "batch_window": None,
        "table_name": TARGET_TABLE,
        "load_type": "INCREMENTAL_UPSERT_SCD1",
        "target_database": str(target),
        "start_time": timestamp(),
        "end_time": None,
        "status": "FAILED",
        "acceptance_decision": "REJECTED",
        "pipeline_action": "STOP_AND_ROLLBACK",
        "records_received": 0,
        "records_inserted": 0,
        "records_updated": 0,
        "records_rejected": 0,
        "rolled_back": False,
        "retry_attempts": 0,
        "per_table_counts": {},
        "validation_results": {"pre_load": "NOT_RUN", "post_load": "NOT_RUN"},
        "error_code": None,
        "error_message": None,
        "reviewer": reviewer if approve_warnings else None,
        "remarks": remarks if approve_warnings else None,
        "duration_seconds": 0,
        "code_version": CODE_VERSION,
    }
    conn = None
    try:
        manifest, files, hashes = load_approved_handover(
            transformation_run_id, expected_batch_id=expected_batch_id
        )
        meta["batch_id"] = manifest["batch_id"]
        meta["batch_window"] = manifest.get("batch_window")
        meta["parent_extraction_run_id"] = manifest.get("parent_extraction_run_id")
        meta["source_file_sha256"] = hashes
        meta["handover_decision"] = manifest["acceptance_decision"]
        meta["excluded_records_count"] = len(files["excluded_records.json"])
        records = prepare_records_for_loading(files["term_grade_results.json"], manifest["batch_id"])
        meta["records_received"] = len(records)
        checked = validate_data_integrity(records)
        if not checked["valid"]:
            meta["records_rejected"] = len(records)
            meta["validation_results"]["pre_load"] = {
                "status": "FAILED", "invalid_record_count": len(checked["invalid_records"]),
                "errors": checked["errors"][:50],
            }
            for item in checked["invalid_records"]:
                append_jsonl(REJECTED_LOG, {
                    "timestamp": timestamp(), "load_run_id": meta["run_id"],
                    "batch_id": meta["batch_id"], "record_index": item["record_index"],
                    "record_key": item["key"], "reasons": item["reasons"],
                    "action": "BATCH_REJECTED_NO_ROWS_LOADED",
                })
            raise LoadError("Pre-load record validation failed: " + "; ".join(checked["errors"][:10]))
        warnings = checked["warnings"]
        meta["validation_results"]["pre_load"] = {
            "status": "WARNING" if warnings else "PASS",
            "handover_status": "APPROVED", "record_count_match": True,
            "record_count": len(records), "source_sha256": hashes,
            "warnings_count": len(warnings), "warnings_sample": warnings[:15],
        }
        if warnings and not approve_warnings:
            meta["status"] = "MANUAL_REVIEW"
            meta["acceptance_decision"] = "MANUAL_REVIEW"
            meta["pipeline_action"] = "HOLD_BATCH"
            meta["error_message"] = "Non-critical Load warnings require an ETL reviewer"
            return meta
        if approve_warnings and (not reviewer or not reviewer.strip() or not remarks or not remarks.strip()):
            raise LoadError("--approve-warnings requires --reviewer and --remarks")
        # Check free storage relative to this approved batch, not a fixed dataset-size guess.
        target.parent.mkdir(parents=True, exist_ok=True)
        available = shutil.disk_usage(target.parent).free
        input_bytes = sum((APPROVED_DIR / transformation_run_id / "outputs" / name).stat().st_size for name in SOURCE_FILES)
        estimated_need = 1024 * 1024 + input_bytes * 4
        if available < estimated_need:
            raise LoadError(f"Insufficient database disk space: available={available}, needed={estimated_need}")
        for attempt in range(retries + 1):
            meta["retry_attempts"] = attempt
            try:
                conn = connect_to_target_db(target)
                initialize_and_check_schema(conn)
                conn.execute("BEGIN IMMEDIATE")
                already = conn.execute(
                    "SELECT status,transformation_run_id FROM load_batches WHERE batch_id=?",
                    (meta["batch_id"],),
                ).fetchone()
                if already and already[0] == "SUCCESS":
                    if already[1] != transformation_run_id:
                        raise LoadError("Batch ID was previously used by another Transformation run")
                    conn.execute("ROLLBACK")
                    meta.update(status="SKIPPED", acceptance_decision="APPROVED",
                                pipeline_action="ALREADY_LOADED_NO_CHANGE")
                    meta["validation_results"]["post_load"] = "ALREADY_LOADED"
                    return meta
                dim_counts = _write_dimensions(conn, records)
                inserted, updated = _write_facts(conn, records)
                meta["records_inserted"] = inserted
                meta["records_updated"] = updated
                meta["per_table_counts"] = {**dim_counts, TARGET_TABLE: len(records)}
                meta["validation_results"]["post_load"] = post_load_validation(
                    conn, records, meta["batch_id"]
                )
                if len(records) != inserted + updated + meta["records_rejected"]:
                    raise LoadError("Reconciliation failed: received != inserted + updated + rejected")
                meta.update(status="SUCCESS", acceptance_decision="APPROVED", pipeline_action="PUBLISH_BATCH")
                meta["end_time"] = timestamp()
                meta["duration_seconds"] = round(time.monotonic() - started, 3)
                conn.execute("""INSERT INTO load_batches (
                    batch_id,load_run_id,transformation_run_id,parent_extraction_run_id,
                    batch_window,load_type,target_table,start_time,end_time,status,
                    records_received,records_inserted,records_updated,records_rejected,
                    validation_results,duration_seconds,code_version,reviewer,remarks,error_message
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    load_run_id=excluded.load_run_id, transformation_run_id=excluded.transformation_run_id,
                    parent_extraction_run_id=excluded.parent_extraction_run_id,
                    batch_window=excluded.batch_window, load_type=excluded.load_type,
                    target_table=excluded.target_table, start_time=excluded.start_time,
                    end_time=excluded.end_time, status=excluded.status,
                    records_received=excluded.records_received, records_inserted=excluded.records_inserted,
                    records_updated=excluded.records_updated, records_rejected=excluded.records_rejected,
                    validation_results=excluded.validation_results,
                    duration_seconds=excluded.duration_seconds, code_version=excluded.code_version,
                    reviewer=excluded.reviewer, remarks=excluded.remarks, error_message=NULL
                WHERE load_batches.status != 'SUCCESS'""", _metadata_values(meta))
                conn.execute("COMMIT")
                return meta
            except sqlite3.OperationalError as exc:
                if conn and conn.in_transaction:
                    conn.execute("ROLLBACK")
                    meta["rolled_back"] = True
                if "locked" in str(exc).lower() and attempt < retries:
                    if conn:
                        conn.close()
                        conn = None
                    time.sleep(retry_wait_seconds)
                    continue
                raise
            except Exception:
                if conn and conn.in_transaction:
                    conn.execute("ROLLBACK")
                    meta["rolled_back"] = True
                raise
            finally:
                if conn:
                    conn.close()
                    conn = None
    except Exception as error:
        meta["status"] = "FAILED"
        meta["acceptance_decision"] = "REJECTED"
        meta["pipeline_action"] = "STOP_AND_ROLLBACK"
        meta["records_inserted"] = 0
        meta["records_updated"] = 0
        meta["error_code"] = type(error).__name__
        meta["error_message"] = str(error)
        # An unsuccessful batch commits no facts: all received rows are rejected.
        if meta["records_received"]:
            meta["records_rejected"] = meta["records_received"]
        return meta
    finally:
        meta["end_time"] = meta["end_time"] or timestamp()
        meta["duration_seconds"] = round(time.monotonic() - started, 3)
        for path, entry in (
            (LOAD_LOG, meta),
            (NOTIFICATION_LOG, {
                "timestamp": timestamp(), "load_run_id": meta["run_id"],
                "transformation_run_id": transformation_run_id,
                "batch_id": meta["batch_id"], "status": meta["status"],
                "table_name": TARGET_TABLE, "records_received": meta["records_received"],
                "target_database": str(target),
                "recipient_role": (
                    "Dashboard / Reporting Maintainer" if meta["status"] in ("SUCCESS", "SKIPPED")
                    else "ETL Developer / Pipeline Maintainer"
                ),
                "message": (
                    "Reporting batch ready" if meta["status"] == "SUCCESS"
                    else "Already loaded" if meta["status"] == "SKIPPED"
                    else "Load held for review" if meta["status"] == "MANUAL_REVIEW"
                    else "Load rejected or failed; review error log"
                ),
            }),
        ):
            try:
                append_jsonl(path, entry)
            except OSError as logging_error:
                # An already committed database transaction must not be mislabeled FAILED.
                print(f"WARNING: could not write {path}: {logging_error}", file=sys.stderr)



@flow(name="EduLITE Stage 3 Loading")
def loading_flow(
    run_id: str,
    target_database: Path = DEFAULT_TARGET_DB,
    approve_warnings: bool = False,
    reviewer: str | None = None,
    remarks: str | None = None,
    retries: int = 2,
    retry_wait_seconds: float = 2.0,
    expected_batch_id: str | None = None,
) -> dict[str, Any]:
    """Prefect flow wrapper for Stage 3 Loading."""
    return run_loading_pipeline(
        run_id,
        target_database,
        approve_warnings=approve_warnings,
        reviewer=reviewer,
        remarks=remarks,
        retries=retries,
        retry_wait_seconds=retry_wait_seconds,
        expected_batch_id=expected_batch_id,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default=None, help="Approved Transformation run ID (TRN_...); defaults to latest approved handover")
    parser.add_argument("--batch-id", default=None, help="Approved Transformation batch ID (BATCH_...)")
    parser.add_argument("--database", type=Path, default=DEFAULT_TARGET_DB,
                        help="SQLite reporting database path")
    parser.add_argument("--approve-warnings", action="store_true",
                        help="Document an ETL reviewer override for non-critical Load warnings")
    parser.add_argument("--reviewer", help="Responsible reviewer name / role")
    parser.add_argument("--remarks", help="Reviewer justification")
    parser.add_argument("--retries", type=int, default=2, help="SQLite busy/locked retries")
    parser.add_argument("--retry-wait", type=float, default=2.0, help="Seconds between retries")
    args = parser.parse_args()
    if args.retries < 0 or args.retry_wait < 0:
        parser.error("Retry settings must be nonnegative")
    try:
        if args.run_id:
            run_id = args.run_id
        elif args.batch_id:
            run_id = find_approved_run_id_by_batch_id(args.batch_id)
        else:
            run_id = find_latest_approved_run_id()
    except LoadError as exc:
        print(json.dumps({"status": "FAILED", "error": str(exc)}, indent=2))
        return 1
    meta = loading_flow(
        run_id, args.database, approve_warnings=args.approve_warnings,
        reviewer=args.reviewer, remarks=args.remarks,
        retries=args.retries, retry_wait_seconds=args.retry_wait,
        expected_batch_id=args.batch_id,
    )
    print(json.dumps({
        "load_run_id": meta["run_id"], "transformation_run_id": meta["transformation_run_id"],
        "batch_id": meta["batch_id"], "handover_manifest": meta["handover_manifest"],
        "excluded_records": meta["excluded_records_count"],
        "status": meta["status"], "decision": meta["acceptance_decision"],
        "action": meta["pipeline_action"],
        "received": meta["records_received"], "inserted": meta["records_inserted"],
        "updated": meta["records_updated"], "rejected": meta["records_rejected"],
        "error": meta["error_message"],
    }, indent=2))
    return 0 if meta["status"] in ("SUCCESS", "SKIPPED", "MANUAL_REVIEW") else 1


if __name__ == "__main__":
    sys.exit(main())
