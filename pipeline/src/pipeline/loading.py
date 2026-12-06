"""EduLITE Assessment Analytics — Stage 3: Loading Module.

Provides modular, unit-testable functions for:
1. Preparing transformed term-grade records for the target database schema
2. Validating data integrity and loading constraints
3. Handling target database connections and connection failures
4. Identifying existing vs. new records against the target database
5. Executing database insertion with atomic commit / rollback error handling
"""

from __future__ import annotations

from typing import Any, Callable, Iterable

TARGET_COLUMNS = (
    "student_id",
    "student_name",
    "grade_level",
    "section_id",
    "section_name",
    "subject_id",
    "subject_name",
    "term",
    "status",
    "written_work_percentage",
    "performance_task_percentage",
    "summative_test_percentage",
    "initial_grade",
    "term_grade",
    "term_grade_status",
    "batch_id",
)

REQUIRED_FIELDS = (
    "student_id",
    "subject_id",
    "term",
    "grade_level",
    "section_id",
)

VALID_TERMS = (1, 2, 3)


def _to_id(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def record_primary_key(record: dict[str, Any]) -> tuple[str | None, str | None, Any]:
    """Return the composite natural/primary key (student_id, subject_id, term)."""
    return (
        _to_id(record.get("student_id")),
        _to_id(record.get("subject_id")),
        record.get("term"),
    )


# ============================================================
# 1. Data Preparation for Loading
# ============================================================

def prepare_records_for_loading(
    transformed_records: Iterable[dict[str, Any]],
    batch_id: str | None = None,
) -> list[dict[str, Any]]:
    """
    Transform EduLITE `term_grade_results` records into flat dictionaries
    matching the target database table structure (`TARGET_COLUMNS`).
    """
    if transformed_records is None:
        raise ValueError("transformed_records cannot be None.")

    prepared: list[dict[str, Any]] = []

    for rec in transformed_records:
        if not isinstance(rec, dict):
            raise TypeError("Each transformed record must be a dictionary.")

        components = rec.get("components") if isinstance(rec.get("components"), dict) else {}
        ww = components.get("written_work") if isinstance(components.get("written_work"), dict) else {}
        pt = components.get("performance_task") if isinstance(components.get("performance_task"), dict) else {}
        st = components.get("summative_test") if isinstance(components.get("summative_test"), dict) else {}

        prepared.append({
            "student_id": _to_id(rec.get("student_id")),
            "student_name": rec.get("student_name").strip() if isinstance(rec.get("student_name"), str) else rec.get("student_name"),
            "grade_level": rec.get("grade_level"),
            "section_id": _to_id(rec.get("section_id")),
            "section_name": rec.get("section_name").strip() if isinstance(rec.get("section_name"), str) else rec.get("section_name"),
            "subject_id": _to_id(rec.get("subject_id")),
            "subject_name": rec.get("subject_name").strip() if isinstance(rec.get("subject_name"), str) else rec.get("subject_name"),
            "term": rec.get("term"),
            "status": rec.get("status"),
            "written_work_percentage": ww.get("percentage", rec.get("written_work_percentage")),
            "performance_task_percentage": pt.get("percentage", rec.get("performance_task_percentage")),
            "summative_test_percentage": st.get("component_percentage", rec.get("summative_test_percentage")),
            "initial_grade": rec.get("initial_grade"),
            "term_grade": rec.get("term_grade"),
            "term_grade_status": rec.get("term_grade_status"),
            "batch_id": batch_id if batch_id is not None else rec.get("batch_id"),
        })

    return prepared


# ============================================================
# 2. Existing & New Record Identification
# ============================================================

def validate_existing_records(
    prepared_records: list[dict[str, Any]],
    db_connection: Any,
) -> dict[str, list[dict[str, Any]]]:
    """
    Query existing primary keys from the target database connection,
    identify records that already exist, and exclude them from insertion.
    """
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
    """
    Identify and return only new records not present in the target database,
    never including unrelated existing records from the database.
    """
    result = validate_existing_records(prepared_records, db_connection)
    return result["eligible_records"]


# ============================================================
# 3. Data Integrity & Loading Validation
# ============================================================

def validate_data_integrity(
    prepared_records: list[dict[str, Any]],
    valid_student_ids: set[str] | None = None,
    valid_subject_ids: set[str] | None = None,
    valid_section_ids: set[str] | None = None,
) -> dict[str, Any]:
    """
    Validate target database constraints:
    - Required fields present and non-empty
    - Primary key uniqueness on (student_id, subject_id, term)
    - Foreign key integrity (student_id, subject_id, section_id) when reference sets are provided
    - Domain validity (term in 1..3, grade_level > 0 int, initial_grade in 0..100, term_grade in 60..100)
    """
    eligible_records: list[dict[str, Any]] = []
    invalid_records: list[dict[str, Any]] = []
    errors: list[str] = []
    seen_keys: set[tuple[str | None, str | None, Any]] = set()

    for idx, rec in enumerate(prepared_records):
        rec_errors: list[str] = []

        # Required fields
        for field in REQUIRED_FIELDS:
            val = rec.get(field)
            if val is None or (isinstance(val, str) and not val.strip()):
                rec_errors.append(f"Record {idx}: missing required field '{field}'.")

        # Term domain check
        term = rec.get("term")
        if term is not None and (isinstance(term, bool) or not isinstance(term, int) or term not in VALID_TERMS):
            rec_errors.append(f"Record {idx}: invalid term '{term}' (must be 1, 2, or 3).")

        # Grade level check
        grade_level = rec.get("grade_level")
        if grade_level is not None and (isinstance(grade_level, bool) or not isinstance(grade_level, int) or grade_level <= 0):
            rec_errors.append(f"Record {idx}: invalid grade_level '{grade_level}' (must be a positive integer).")

        # Initial grade range check
        initial_grade = rec.get("initial_grade")
        if initial_grade is not None and (not _is_number(initial_grade) or not (0 <= initial_grade <= 100)):
            rec_errors.append(f"Record {idx}: initial_grade '{initial_grade}' out of range 0–100.")

        # Term grade range check
        term_grade = rec.get("term_grade")
        if term_grade is not None and (not _is_number(term_grade) or not (60 <= term_grade <= 100)):
            rec_errors.append(f"Record {idx}: term_grade '{term_grade}' out of range 60–100.")

        # Foreign key checks
        student_id = _to_id(rec.get("student_id"))
        subject_id = _to_id(rec.get("subject_id"))
        section_id = _to_id(rec.get("section_id"))

        if valid_student_ids is not None and student_id is not None and student_id not in valid_student_ids:
            rec_errors.append(f"Record {idx}: invalid foreign key student_id '{student_id}'.")

        if valid_subject_ids is not None and subject_id is not None and subject_id not in valid_subject_ids:
            rec_errors.append(f"Record {idx}: invalid foreign key subject_id '{subject_id}'.")

        if valid_section_ids is not None and section_id is not None and section_id not in valid_section_ids:
            rec_errors.append(f"Record {idx}: invalid foreign key section_id '{section_id}'.")

        # Duplicate primary key check
        pk = record_primary_key(rec)
        if all(part is not None for part in pk):
            if pk in seen_keys:
                rec_errors.append(f"Record {idx}: duplicate primary key {pk}.")
            else:
                seen_keys.add(pk)

        if rec_errors:
            errors.extend(rec_errors)
            invalid_records.append({"record": rec, "errors": rec_errors})
        else:
            eligible_records.append(rec)

    return {
        "valid": len(errors) == 0,
        "eligible_records": eligible_records,
        "invalid_records": invalid_records,
        "errors": errors,
    }


def validate_records_for_loading(
    transformed_records: Iterable[dict[str, Any]],
    batch_id: str | None = None,
    valid_student_ids: set[str] | None = None,
    valid_subject_ids: set[str] | None = None,
    valid_section_ids: set[str] | None = None,
) -> dict[str, Any]:
    """
    Prepare and run full loading validations on a transformed dataset,
    returning all records eligible for target database insertion.
    """
    prepared = prepare_records_for_loading(transformed_records, batch_id=batch_id)
    if not prepared:
        return {
            "valid": False,
            "eligible_records": [],
            "invalid_records": [],
            "errors": ["No records provided for loading."],
        }

    return validate_data_integrity(
        prepared,
        valid_student_ids=valid_student_ids,
        valid_subject_ids=valid_subject_ids,
        valid_section_ids=valid_section_ids,
    )


# ============================================================
# 4. Database Connection & Execution (Insert / Commit / Rollback)
# ============================================================

def connect_to_target_db(db_connector: Callable[[], Any]) -> dict[str, Any]:
    """
    Attempt to open a target database connection via `db_connector`.
    Returns a structured status dictionary on connection failure instead of
    allowing downstream insertion to run.
    """
    try:
        connection = db_connector()
        return {
            "connected": True,
            "connection": connection,
            "error_type": None,
            "error_message": None,
        }
    except Exception as exc:
        return {
            "connected": False,
            "connection": None,
            "error_type": "CONNECTION_ERROR",
            "error_message": f"Database connection failed: {exc}",
        }


def execute_database_load(
    db_connection: Any,
    records: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Insert eligible records into the target database using `db_connection`.
    Commits on success; rolls back and returns an error response on failure.
    """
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


def run_loading_pipeline(
    db_connector: Callable[[], Any],
    transformed_records: Iterable[dict[str, Any]],
    batch_id: str | None = None,
    valid_student_ids: set[str] | None = None,
    valid_subject_ids: set[str] | None = None,
    valid_section_ids: set[str] | None = None,
) -> dict[str, Any]:
    """
    End-to-end Stage 3 Loading orchestrator:
    1. Prepare & validate records
    2. Connect to target DB (returns CONNECTION_ERROR without inserting on failure)
    3. Filter out existing records (keep only new records)
    4. Insert new records with commit / rollback handling
    """
    validation = validate_records_for_loading(
        transformed_records=transformed_records,
        batch_id=batch_id,
        valid_student_ids=valid_student_ids,
        valid_subject_ids=valid_subject_ids,
        valid_section_ids=valid_section_ids,
    )

    if not validation["valid"]:
        return {
            "status": "FAILED",
            "error_type": "VALIDATION_ERROR",
            "error_message": "; ".join(validation["errors"]),
            "errors": validation["errors"],
            "records_inserted": 0,
            "rolled_back": False,
        }

    conn_result = connect_to_target_db(db_connector)
    if not conn_result["connected"]:
        return {
            "status": "FAILED",
            "error_type": conn_result["error_type"],
            "error_message": conn_result["error_message"],
            "records_inserted": 0,
            "rolled_back": False,
        }

    db_connection = conn_result["connection"]
    new_records = identify_new_records(validation["eligible_records"], db_connection)
    return execute_database_load(db_connection, new_records)
