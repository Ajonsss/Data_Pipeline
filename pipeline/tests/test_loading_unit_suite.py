# Author: Angel Bert M. Gonzalez & Krenz Gerome E. Robiso
# Date: 2026-12-16
# Test Suite: Loading
# Description: Strictly mocked unit tests covering all eight Loading SQA test cases.

"""Test Suite: Loading (Strictly Mocked Unit Tests — Test Cases 1 to 8).

Every test case uses `unittest.mock.MagicMock` exclusively and never connects
to or writes to any actual database.

Run just these 8 unit tests:
    uv run --no-sync python -m unittest tests.test_loading_unit_suite -v
"""

from __future__ import annotations

import os
os.environ["EDULITE_DISABLE_PREFECT"] = "1"  # Disable Prefect orchestration during isolated unit tests.

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

SRC_DIR = Path(__file__).resolve().parents[1] / "src" / "pipeline"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from loading import (  # noqa: E402
    TARGET_COLUMNS,
    execute_database_load,
    handle_database_connection,
    identify_new_records,
    prepare_records_for_loading,
    validate_data_integrity,
    validate_existing_records,
    validate_records_for_loading,
)


def make_transformed_record(
    student_id: str = "STU_001",
    student_name: str = "Juan Dela Cruz",
    grade_level: int = 4,
    section_id: str = "SEC_001",
    section_name: str = "Sampaguita",
    subject_id: str = "SUB_001",
    subject_name: str = "Mathematics 4",
    term: int = 1,
    ww_pct: float = 90.0,
    pt_pct: float = 88.0,
    st_pct: float = 87.2,
    initial_grade: float = 88.16,
    term_grade: int = 92,
) -> dict:
    return {
        "student_id": student_id,
        "student_name": student_name,
        "grade_level": grade_level,
        "section_id": section_id,
        "section_name": section_name,
        "subject_id": subject_id,
        "subject_name": subject_name,
        "term": term,
        "status": "COMPLETE",
        "components": {
            "written_work": {"status": "COMPLETE", "percentage": ww_pct},
            "performance_task": {"status": "COMPLETE", "percentage": pt_pct},
            "summative_test": {"status": "COMPLETE", "component_percentage": st_pct},
        },
        "initial_grade": initial_grade,
        "term_grade": term_grade,
        "term_grade_status": "COMPLETE",
    }


class TestLoadingUnitSuite(unittest.TestCase):
    """Strictly isolated unit tests for Test Cases 1–8 (zero real DB access)."""

    # Test Case 1: Successful Data Preparation for Loading
    def test_case_1_successful_data_preparation_for_loading(self):
        transformed = [
            make_transformed_record(student_id="STU_001", term=1, initial_grade=88.16, term_grade=92),
            make_transformed_record(student_id="STU_002", student_name="Maria Santos", term=2, initial_grade=92.5, term_grade=95),
        ]
        prepared = prepare_records_for_loading(transformed, batch_id="BATCH_UNIT_001")

        self.assertEqual(len(prepared), 2)
        for rec in prepared:
            self.assertEqual(tuple(rec.keys()), TARGET_COLUMNS)
            self.assertEqual(rec["batch_id"], "BATCH_UNIT_001")
        self.assertEqual(prepared[0]["written_work_percentage"], 90.0)
        self.assertEqual(prepared[0]["performance_task_percentage"], 88.0)
        self.assertEqual(prepared[0]["summative_test_percentage"], 87.2)
        self.assertEqual(prepared[1]["student_id"], "STU_002")

    # Test Case 2: Existing Record Validation
    def test_case_2_existing_record_validation(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", term=1),
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", term=2),
            make_transformed_record(student_id="STU_002", subject_id="SUB_001", term=1),
        ], batch_id="BATCH_UNIT_002")

        mock_db = MagicMock()
        mock_db.fetch_existing_keys.return_value = [
            ("STU_001", "SUB_001", 1),
            ("STU_002", "SUB_001", 1),
        ]

        result = validate_existing_records(prepared, mock_db)

        mock_db.fetch_existing_keys.assert_called_once()
        self.assertEqual(len(result["existing_records"]), 2)
        self.assertEqual(len(result["eligible_records"]), 1)
        self.assertEqual(result["eligible_records"][0]["term"], 2)

    # Test Case 3: New Record Identification
    def test_case_3_new_record_identification(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_010", subject_id="SUB_002", term=1),
            make_transformed_record(student_id="STU_011", subject_id="SUB_002", term=1),
        ], batch_id="BATCH_UNIT_003")

        mock_db = MagicMock()
        mock_db.fetch_existing_keys.return_value = [
            ("STU_999", "SUB_999", 3),
            ("STU_888", "SUB_888", 2),
        ]

        new_records = identify_new_records(prepared, mock_db)

        mock_db.fetch_existing_keys.assert_called_once()
        returned_ids = {r["student_id"] for r in new_records}
        self.assertEqual(returned_ids, {"STU_010", "STU_011"})
        self.assertNotIn("STU_999", returned_ids)
        self.assertNotIn("STU_888", returned_ids)

    # Test Case 4: Database Connection Error Handling
    def test_case_4_database_connection_error_handling(self):
        prepared = prepare_records_for_loading([make_transformed_record()], batch_id="BATCH_UNIT_004")
        failing_connector = Mock(side_effect=ConnectionError("Simulated target database connection timeout"))
        # Mock the downstream DB-write function itself: it must never be reached.
        with patch("loading.execute_database_load") as database_write:
            response = handle_database_connection(failing_connector, prepared)

        failing_connector.assert_called_once_with()
        database_write.assert_not_called()
        self.assertEqual(response["status"], "FAILED")
        self.assertEqual(response["error_type"], "CONNECTION_ERROR")
        self.assertIn("connection timeout", response["error_message"])
        self.assertEqual(response["records_inserted"], 0)

    # Test Case 5: Data Integrity Validation
    def test_case_5_data_integrity_validation(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=1),
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=1),  # Duplicate PK
            make_transformed_record(student_id=None, subject_id="SUB_001", section_id="SEC_001", term=2),       # Missing required field
            make_transformed_record(student_id="STU_002", subject_id="SUB_INVALID", section_id="SEC_001", term=3),  # Invalid FK
        ], batch_id="BATCH_UNIT_005")

        result = validate_data_integrity(
            prepared,
            valid_student_ids={"STU_001", "STU_002"},
            valid_subject_ids={"SUB_001"},
            valid_section_ids={"SEC_001"},
        )

        self.assertFalse(result["valid"])
        self.assertEqual(result["eligible_records"], [])
        self.assertEqual(len(result["invalid_records"]), 3)
        combined = " ".join(result["errors"])
        self.assertIn("Duplicate student-subject-term primary key", combined)
        self.assertIn("Required value missing: student_id", combined)
        self.assertIn("Invalid foreign key reference: subject_id 'SUB_INVALID'", combined)

    # Test Case 6: Successful Loading Validation
    def test_case_6_successful_loading_validation(self):
        transformed = [
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=1),
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=2),
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=3),
        ]

        result = validate_records_for_loading(
            transformed,
            batch_id="BATCH_UNIT_006",
            valid_student_ids={"STU_001"},
            valid_subject_ids={"SUB_001"},
            valid_section_ids={"SEC_001"},
        )

        self.assertTrue(result["valid"])
        self.assertEqual(result["errors"], [])
        self.assertEqual(len(result["eligible_records"]), 3)

    # Test Case 7: Loading Failure Handling (Mocked Rollback, Zero Real DB)
    def test_case_7_loading_failure_handling(self):
        prepared = prepare_records_for_loading([make_transformed_record()], batch_id="BATCH_UNIT_007")
        mock_db = MagicMock()
        mock_db.insert_records.side_effect = RuntimeError("UNIQUE constraint failed: fact_term_grades.pk")

        response = execute_database_load(mock_db, prepared)

        self.assertEqual(response["status"], "FAILED")
        self.assertTrue(response["rolled_back"])
        self.assertEqual(response["records_inserted"], 0)
        self.assertIn("UNIQUE constraint failed", response["error_message"])
        mock_db.insert_records.assert_called_once_with(prepared)
        mock_db.rollback.assert_called_once()
        mock_db.commit.assert_not_called()

    # Test Case 8: Successful Database Insertion (Mocked, Zero Real DB Write)
    def test_case_8_successful_database_insertion(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_001", term=1),
            make_transformed_record(student_id="STU_002", term=1),
        ], batch_id="BATCH_UNIT_008")
        mock_db = MagicMock()

        response = execute_database_load(mock_db, prepared)

        self.assertEqual(response["status"], "SUCCESS")
        self.assertEqual(response["records_inserted"], 2)
        self.assertFalse(response["rolled_back"])
        self.assertIsNone(response["error_message"])
        mock_db.insert_records.assert_called_once_with(prepared)
        mock_db.commit.assert_called_once()
        mock_db.rollback.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
