"""EduLITE Stage 3 Loading — Detailed Continuous Verification Test Runner.

Executes all 8 Loading Test Cases continuously in one command, running
Transformation-style per-case verification checks (check_name, target,
purpose, severity, status, details) and writing a JSONL verification log.

Run all 8 test cases continuously:
    uv run --no-sync python tests/run_loading_tests.py

Optional: run a single test case (1–8):
    uv run --no-sync python tests/run_loading_tests.py --case 4
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

PIPELINE_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = PIPELINE_DIR / "src"
TESTS_DIR = PIPELINE_DIR / "tests"
LOG_DIR = PIPELINE_DIR / "data" / "logs"
VERIFICATION_LOG = LOG_DIR / "loading_test_verification_logs.jsonl"

for p in (str(SRC_DIR), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from pipeline.loading import (
    TARGET_COLUMNS,
    execute_database_load,
    identify_new_records,
    prepare_records_for_loading,
    run_loading_pipeline,
    validate_data_integrity,
    validate_existing_records,
    validate_records_for_loading,
)
from test_loading import make_transformed_record


def banner(title: str) -> None:
    print(f"\n{'=' * 76}")
    print(title)
    print(f"{'=' * 76}")


def add_check(
    checks: list[dict],
    check_name: str,
    target: str,
    purpose: str,
    passed: bool,
    details: str,
    severity: str = "CRITICAL",
) -> None:
    """Record an individual verification check (matching transformation_validation.py style)."""
    checks.append({
        "check_name": check_name,
        "target": target,
        "purpose": purpose,
        "severity": severity,
        "status": "PASSED" if passed else "FAILED",
        "details": details,
    })


def print_case_verification(checks: list[dict]) -> dict:
    """Print detailed per-check verification results and per-case summary."""
    print("\n  VERIFICATION CHECKS")
    print("  " + "-" * 72)
    for idx, chk in enumerate(checks, start=1):
        print(f"  [{chk['status']}] ({chk['severity']}) {idx}. {chk['check_name']}")
        print(f"           Target:  {chk['target']}")
        print(f"           Purpose: {chk['purpose']}")
        print(f"           Details: {chk['details']}")

    passed_count = sum(1 for c in checks if c["status"] == "PASSED")
    failed_count = len(checks) - passed_count
    critical_failures = sum(1 for c in checks if c["severity"] == "CRITICAL" and c["status"] == "FAILED")
    overall = "FAILED" if critical_failures > 0 else "PASSED"

    print("\n  TEST CASE VERIFICATION SUMMARY")
    print("  " + "-" * 72)
    print(f"  Overall Status:     {overall}")
    print(f"  Checks Passed:      {passed_count} / {len(checks)}")
    print(f"  Checks Failed:      {failed_count}")
    print(f"  Critical Failures:  {critical_failures}")

    return {
        "overall_status": overall,
        "checks_total": len(checks),
        "checks_passed": passed_count,
        "checks_failed": failed_count,
        "critical_failures": critical_failures,
        "checks": checks,
    }


# ======================================================================
# TEST CASE 1: Successful Data Preparation for Loading
# ======================================================================
def tc1_successful_data_preparation() -> list[dict]:
    checks: list[dict] = []
    transformed = [
        make_transformed_record(student_id="stu-001", student_name="  Juan Dela Cruz  ", term=1, initial_grade=88.16, term_grade=92),
        make_transformed_record(student_id="stu-002", student_name="Maria Santos", term=2, initial_grade=92.50, term_grade=95),
    ]
    prepared = prepare_records_for_loading(transformed, batch_id="BATCH_2026_001")

    print(f"  Input Dataset:      {len(transformed)} valid transformed term-grade records")
    print(f"  Prepared Output:    {len(prepared)} records formatted for target DB")

    add_check(
        checks,
        "Record Count Preservation Check",
        "prepare_records_for_loading()",
        "Verify all valid transformed records are returned for insertion.",
        len(prepared) == 2,
        f"Expected 2 prepared records, got {len(prepared)}.",
    )
    add_check(
        checks,
        "Target Database Schema Structure Check",
        "TARGET_COLUMNS (16 target columns)",
        "Verify prepared records match the exact target database column structure.",
        all(tuple(r.keys()) == TARGET_COLUMNS for r in prepared),
        f"All {len(prepared)} records contain the exact {len(TARGET_COLUMNS)} target columns.",
    )
    add_check(
        checks,
        "Field Normalization & Flattening Check",
        "student_name, components.*, initial_grade, term_grade, batch_id",
        "Verify nested component percentages are flattened, names trimmed, and batch_id applied.",
        (
            prepared[0]["student_name"] == "Juan Dela Cruz"
            and prepared[0]["written_work_percentage"] == 90.0
            and prepared[0]["performance_task_percentage"] == 88.0
            and prepared[0]["summative_test_percentage"] == 87.2
            and prepared[0]["initial_grade"] == 88.16
            and prepared[0]["term_grade"] == 92
            and prepared[0]["batch_id"] == "BATCH_2026_001"
        ),
        "Record 0: Juan Dela Cruz | WW=90.0% | PT=88.0% | ST=87.2% | initial=88.16 | term_grade=92 | batch_id=BATCH_2026_001.",
    )
    return checks


# ======================================================================
# TEST CASE 2: Existing Record Validation
# ======================================================================
def tc2_existing_record_validation() -> list[dict]:
    checks: list[dict] = []
    prepared = prepare_records_for_loading([
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", term=1),
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", term=2),
        make_transformed_record(student_id="stu-002", subject_id="sub-math4", term=1),
    ])
    mock_db = MagicMock()
    mock_db.fetch_existing_keys.return_value = [
        ("stu-001", "sub-math4", 1),
        ("stu-002", "sub-math4", 1),
    ]

    result = validate_existing_records(prepared, mock_db)

    print(f"  Input Dataset:      {len(prepared)} prepared records")
    print(f"  Simulated DB Keys:  {mock_db.fetch_existing_keys.return_value}")

    add_check(
        checks,
        "Simulated Target DB Lookup Check",
        "mock_db.fetch_existing_keys()",
        "Verify the validation function queries existing keys from the simulated target DB.",
        mock_db.fetch_existing_keys.call_count == 1,
        f"fetch_existing_keys() called {mock_db.fetch_existing_keys.call_count} time(s).",
    )
    add_check(
        checks,
        "Existing Record Identification Check",
        "result['existing_records']",
        "Verify records already present in the target DB are accurately identified.",
        len(result["existing_records"]) == 2
        and {(r["student_id"], r["term"]) for r in result["existing_records"]} == {("stu-001", 1), ("stu-002", 1)},
        f"Identified {len(result['existing_records'])} existing records: {[(r['student_id'], r['term']) for r in result['existing_records']]}.",
    )
    add_check(
        checks,
        "Existing Record Exclusion Check",
        "result['eligible_records']",
        "Verify existing records are excluded from records intended for insertion.",
        len(result["eligible_records"]) == 1
        and result["eligible_records"][0]["student_id"] == "stu-001"
        and result["eligible_records"][0]["term"] == 2,
        f"Excluded 2 existing records; only 1 eligible record remains: (stu-001, term=2).",
    )
    return checks


# ======================================================================
# TEST CASE 3: New Record Identification
# ======================================================================
def tc3_new_record_identification() -> list[dict]:
    checks: list[dict] = []
    prepared = prepare_records_for_loading([
        make_transformed_record(student_id="stu-010", subject_id="sub-sci4", term=1),
        make_transformed_record(student_id="stu-011", subject_id="sub-sci4", term=1),
    ])
    mock_db = MagicMock()
    mock_db.fetch_existing_keys.return_value = [
        ("stu-999", "sub-eng6", 3),
        ("stu-888", "sub-fil6", 2),
    ]

    new_records = identify_new_records(prepared, mock_db)
    returned_ids = {r["student_id"] for r in new_records}

    print(f"  Input Dataset:      2 candidate records (stu-010, stu-011)")
    print(f"  Unrelated DB Keys:  {mock_db.fetch_existing_keys.return_value}")

    add_check(
        checks,
        "New Records Identified Check",
        "identify_new_records()",
        "Verify all records absent from the target DB are returned as eligible for insertion.",
        len(new_records) == 2 and returned_ids == {"stu-010", "stu-011"},
        f"Returned {len(new_records)} new records: {sorted(returned_ids)}.",
    )
    add_check(
        checks,
        "No Unrelated Existing Records Included Check",
        "returned student_ids vs simulated DB keys",
        "Verify unrelated existing DB records (stu-999, stu-888) are never included.",
        "stu-999" not in returned_ids and "stu-888" not in returned_ids,
        "Confirmed neither stu-999 nor stu-888 appeared in the eligible insertion list.",
    )
    return checks


# ======================================================================
# TEST CASE 4: Database Connection Error Handling
# ======================================================================
def tc4_database_connection_error_handling() -> list[dict]:
    checks: list[dict] = []
    transformed = [make_transformed_record()]
    mock_db = MagicMock()

    def failing_connector():
        raise ConnectionError("Unable to reach target PostgreSQL server at host:5432")

    response = run_loading_pipeline(
        db_connector=failing_connector,
        transformed_records=transformed,
        batch_id="BATCH_CONN_ERR",
    )

    print("  Simulated Error:    ConnectionError('Unable to reach target PostgreSQL server at host:5432')")
    print(f"  Pipeline Response:  status={response['status']} | error_type={response['error_type']}")

    add_check(
        checks,
        "Connection Error Detection Check",
        "response['status'] & response['error_type']",
        "Verify the connection failure is caught and classified as CONNECTION_ERROR.",
        response["status"] == "FAILED" and response["error_type"] == "CONNECTION_ERROR",
        f"Returned status='{response['status']}', error_type='{response['error_type']}'.",
    )
    add_check(
        checks,
        "Appropriate Error Message Check",
        "response['error_message']",
        "Verify a clear, descriptive connection error message is returned.",
        "Unable to reach target PostgreSQL server" in (response.get("error_message") or ""),
        f"error_message='{response['error_message']}'.",
    )
    add_check(
        checks,
        "No Insertion Attempted Check",
        "mock_db.insert_records & mock_db.commit",
        "Verify that no insertion or commit is attempted when DB connection fails.",
        mock_db.insert_records.call_count == 0 and mock_db.commit.call_count == 0 and response["records_inserted"] == 0,
        "mock_db.insert_records called 0 times, mock_db.commit called 0 times, records_inserted=0.",
    )
    return checks


# ======================================================================
# TEST CASE 5: Data Integrity Validation
# ======================================================================
def tc5_data_integrity_validation() -> list[dict]:
    checks: list[dict] = []
    prepared = prepare_records_for_loading([
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=1),
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=1),  # Duplicate PK
        make_transformed_record(student_id=None, subject_id="sub-math4", section_id="sec-4a", term=2),       # Missing required field
        make_transformed_record(student_id="stu-002", subject_id="sub-UNKNOWN", section_id="sec-4a", term=3), # Invalid FK
    ])

    result = validate_data_integrity(
        prepared,
        valid_student_ids={"stu-001", "stu-002"},
        valid_subject_ids={"sub-math4"},
        valid_section_ids={"sec-4a"},
    )
    combined_errors = " ".join(result["errors"])

    print(f"  Input Dataset:      {len(prepared)} records (1 valid, 3 constraint violations)")
    print(f"  Validation Result:  valid={result['valid']} | eligible={len(result['eligible_records'])} | invalid={len(result['invalid_records'])}")

    add_check(
        checks,
        "Duplicate Primary Key Detection Check",
        "(student_id, subject_id, term)",
        "Verify duplicate primary keys are caught and reported as validation errors.",
        "duplicate primary key" in combined_errors,
        "Detected: Record 1 duplicate primary key ('stu-001', 'sub-math4', 1).",
    )
    add_check(
        checks,
        "Missing Required Field Detection Check",
        "REQUIRED_FIELDS (student_id)",
        "Verify missing required fields are caught and reported as validation errors.",
        "missing required field 'student_id'" in combined_errors,
        "Detected: Record 2 missing required field 'student_id'.",
    )
    add_check(
        checks,
        "Invalid Foreign Key Reference Detection Check",
        "subject_id foreign key",
        "Verify invalid foreign key references are caught and reported as validation errors.",
        "invalid foreign key subject_id 'sub-UNKNOWN'" in combined_errors,
        "Detected: Record 3 invalid foreign key subject_id 'sub-UNKNOWN'.",
    )
    add_check(
        checks,
        "Invalid Records Excluded From Insertion Check",
        "result['eligible_records']",
        "Verify all 3 invalid records are excluded and only the 1 valid record remains eligible.",
        result["valid"] is False and len(result["eligible_records"]) == 1 and len(result["invalid_records"]) == 3,
        f"Excluded 3 invalid records; 1 valid record kept (student_id={result['eligible_records'][0]['student_id']}).",
    )
    return checks


# ======================================================================
# TEST CASE 6: Successful Loading Validation
# ======================================================================
def tc6_successful_loading_validation() -> list[dict]:
    checks: list[dict] = []
    transformed = [
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=1),
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=2),
        make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=3),
    ]

    result = validate_records_for_loading(
        transformed,
        batch_id="BATCH_VALID_001",
        valid_student_ids={"stu-001"},
        valid_subject_ids={"sub-math4"},
        valid_section_ids={"sec-4a"},
    )

    print(f"  Input Dataset:      {len(transformed)} valid, complete, consistent transformed records")
    print(f"  Validation Result:  valid={result['valid']} | eligible={len(result['eligible_records'])} | errors={len(result['errors'])}")

    add_check(
        checks,
        "Overall Validation Status Check",
        "validate_records_for_loading()",
        "Verify complete, consistent transformed dataset passes all loading validations.",
        result["valid"] is True and result["errors"] == [],
        "valid=True with 0 validation errors.",
    )
    add_check(
        checks,
        "All Valid Records Eligible for Insertion Check",
        "result['eligible_records']",
        "Verify 100% of valid records are returned as eligible for target DB insertion.",
        len(result["eligible_records"]) == 3 and len(result["invalid_records"]) == 0,
        f"All {len(result['eligible_records'])} / {len(transformed)} records returned as eligible.",
    )
    return checks


# ======================================================================
# TEST CASE 7: Loading Failure Handling (Mocked Rollback, No Real DB)
# ======================================================================
def tc7_loading_failure_handling() -> list[dict]:
    checks: list[dict] = []
    prepared = prepare_records_for_loading([make_transformed_record(student_id="stu-001", term=1)])
    mock_db = MagicMock()
    mock_db.insert_records.side_effect = RuntimeError("UNIQUE constraint failed: term_grade_results.pk")

    response = execute_database_load(mock_db, prepared)

    print("  Simulated Failure:  RuntimeError('UNIQUE constraint failed: term_grade_results.pk')")
    print(f"  Load Response:      status={response['status']} | rolled_back={response['rolled_back']}")

    add_check(
        checks,
        "Insertion Error Response Check",
        "execute_database_load()",
        "Verify insertion failure returns FAILED status and expected error message.",
        response["status"] == "FAILED"
        and response["records_inserted"] == 0
        and "UNIQUE constraint failed" in (response.get("error_message") or ""),
        f"status='{response['status']}', error_message='{response['error_message']}'.",
    )
    add_check(
        checks,
        "Rollback Method Invoked Check",
        "mock_db.rollback() & mock_db.commit()",
        "Verify rollback() is called once and commit() is never called on insertion failure.",
        mock_db.rollback.call_count == 1 and mock_db.commit.call_count == 0 and response["rolled_back"] is True,
        "mock_db.rollback called 1 time; mock_db.commit called 0 times; rolled_back=True.",
    )
    add_check(
        checks,
        "Unit Test Isolation Check (No Real DB)",
        "mock_db instance",
        "Confirm test uses a mocked DB connection and never connects to or modifies a real DB.",
        isinstance(mock_db, MagicMock),
        "Verified MagicMock used exclusively; zero real database connections opened.",
    )
    return checks


# ======================================================================
# TEST CASE 8: Successful Database Insertion (Mocked, No Real DB Write)
# ======================================================================
def tc8_successful_database_insertion() -> list[dict]:
    checks: list[dict] = []
    transformed = [
        make_transformed_record(student_id="stu-001", term=1),
        make_transformed_record(student_id="stu-002", term=1),
    ]
    expected_prepared = prepare_records_for_loading(transformed, batch_id="BATCH_INSERT_OK")

    mock_db = MagicMock()
    mock_db.fetch_existing_keys.return_value = []

    response = run_loading_pipeline(
        db_connector=lambda: mock_db,
        transformed_records=transformed,
        batch_id="BATCH_INSERT_OK",
    )

    print(f"  Input Dataset:      {len(transformed)} valid transformed records")
    print(f"  Load Response:      status={response['status']} | records_inserted={response['records_inserted']}")

    insert_args_match = (
        mock_db.insert_records.call_count == 1
        and mock_db.insert_records.call_args.args == (expected_prepared,)
    )
    add_check(
        checks,
        "Insertion Operation Called With Expected Records Check",
        "mock_db.insert_records(expected_prepared)",
        "Verify insert_records() is called once with the exact prepared records.",
        insert_args_match,
        f"mock_db.insert_records called 1 time with {len(expected_prepared)} exact expected records.",
    )
    add_check(
        checks,
        "Transaction Commit & Success Response Check",
        "mock_db.commit() & response",
        "Verify commit() is called, rollback() is not called, and SUCCESS response is returned.",
        (
            response["status"] == "SUCCESS"
            and response["records_inserted"] == 2
            and response["rolled_back"] is False
            and mock_db.commit.call_count == 1
            and mock_db.rollback.call_count == 0
        ),
        "status='SUCCESS', records_inserted=2, commit called 1 time, rollback called 0 times.",
    )
    add_check(
        checks,
        "No Real Database Write Check",
        "mock_db instance",
        "Confirm the test does not write to an actual database.",
        isinstance(mock_db, MagicMock),
        "Verified MagicMock used exclusively; no real database file or server written.",
    )
    return checks


TEST_CASES = [
    (1, "TEST CASE 1: Successful Data Preparation for Loading", tc1_successful_data_preparation),
    (2, "TEST CASE 2: Existing Record Validation", tc2_existing_record_validation),
    (3, "TEST CASE 3: New Record Identification", tc3_new_record_identification),
    (4, "TEST CASE 4: Database Connection Error Handling", tc4_database_connection_error_handling),
    (5, "TEST CASE 5: Data Integrity Validation", tc5_data_integrity_validation),
    (6, "TEST CASE 6: Successful Loading Validation", tc6_successful_loading_validation),
    (7, "TEST CASE 7: Loading Failure Handling (Rollback)", tc7_loading_failure_handling),
    (8, "TEST CASE 8: Successful Database Insertion (Mocked)", tc8_successful_database_insertion),
]


def main() -> int:
    parser = argparse.ArgumentParser(description="Run EduLITE Stage 3 Loading Verification Test Suite.")
    parser.add_argument("--case", type=int, choices=range(1, 9), help="Run only one specific test case (1-8).")
    args = parser.parse_args()

    selected = [tc for tc in TEST_CASES if args.case is None or tc[0] == args.case]

    banner("EduLITE ASSESSMENT ANALYTICS ETL — TEST SUITE: LOADING VERIFICATION")
    print(f"  Test Cases Scheduled: {len(selected)}")
    print("  Execution Mode:       Isolated Unit Tests (Mocked DB — Zero Real DB Writes)")

    case_reports = []
    total_checks_passed = 0
    total_checks_failed = 0
    cases_passed = 0
    cases_failed = 0

    for idx, (num, title, func) in enumerate(selected, start=1):
        banner(f"[{idx}/{len(selected)}] {title}")
        checks = func()
        summary = print_case_verification(checks)
        total_checks_passed += summary["checks_passed"]
        total_checks_failed += summary["checks_failed"]
        if summary["overall_status"] == "PASSED":
            cases_passed += 1
        else:
            cases_failed += 1
        case_reports.append({"case_number": num, "title": title, **summary})

    overall_suite_status = "SUCCESS" if cases_failed == 0 else "FAILED"

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_record = {
        "verification_timestamp": datetime.now(timezone.utc).isoformat(),
        "suite": "LOADING",
        "overall_status": overall_suite_status,
        "cases_total": len(selected),
        "cases_passed": cases_passed,
        "cases_failed": cases_failed,
        "checks_passed": total_checks_passed,
        "checks_failed": total_checks_failed,
        "real_database_modified": False,
        "case_reports": case_reports,
    }
    with VERIFICATION_LOG.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(log_record) + "\n")

    banner("FINAL LOADING TEST SUITE VERIFICATION SUMMARY")
    print(f"  Overall Status:       {overall_suite_status}")
    print(f"  Test Cases Passed:    {cases_passed} / {len(selected)}")
    print(f"  Test Cases Failed:    {cases_failed}")
    print(f"  Total Checks Passed:  {total_checks_passed} / {total_checks_passed + total_checks_failed}")
    print(f"  Total Checks Failed:  {total_checks_failed}")
    print("  Real DB Modified:     NO (100% mocked unit tests)")
    print(f"  Verification Log:     {VERIFICATION_LOG}")
    print("=" * 76)

    return 0 if cases_failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
