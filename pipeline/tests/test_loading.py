"""Test Suite: Loading (EduLITE Assessment Analytics ETL — Stage 3).

All 8 test cases are isolated unit tests using `unittest.mock.MagicMock`.
No test connects to or modifies any real database.
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

PIPELINE_DIR = Path(__file__).resolve().parents[1]
SRC_DIR = PIPELINE_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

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


def make_transformed_record(
    student_id: str = "stu-001",
    student_name: str = "Juan Dela Cruz",
    grade_level: int = 4,
    section_id: str = "sec-4a",
    section_name: str = "Sampaguita",
    subject_id: str = "sub-math4",
    subject_name: str = "Mathematics 4",
    term: int = 1,
    ww_pct: float = 90.0,
    pt_pct: float = 88.0,
    st_pct: float = 87.2,
    initial_grade: float = 88.16,
    term_grade: int = 92,
) -> dict:
    """Build a realistic EduLITE transformed `term_grade_results` record."""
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
        "term_grade_status": "TRANSMUTED",
    }


class TestLoadingSuite(unittest.TestCase):
    """Unit Test Suite covering Test Cases 1 through 8 for Stage 3 Loading."""

    # ------------------------------------------------------------------
    # Test Case 1: Successful Data Preparation for Loading
    # ------------------------------------------------------------------
    def test_tc1_successful_data_preparation_for_loading(self):
        transformed_dataset = [
            make_transformed_record(student_id="stu-001", student_name="  Juan Dela Cruz  ", term=1, initial_grade=88.16, term_grade=92),
            make_transformed_record(student_id="stu-002", student_name="Maria Santos", term=2, initial_grade=92.50, term_grade=95),
        ]

        prepared = prepare_records_for_loading(transformed_dataset, batch_id="BATCH_2026_001")

        self.assertEqual(len(prepared), 2)
        for rec in prepared:
            self.assertEqual(tuple(rec.keys()), TARGET_COLUMNS)
            self.assertEqual(rec["batch_id"], "BATCH_2026_001")

        self.assertEqual(prepared[0]["student_id"], "stu-001")
        self.assertEqual(prepared[0]["student_name"], "Juan Dela Cruz")
        self.assertEqual(prepared[0]["written_work_percentage"], 90.0)
        self.assertEqual(prepared[0]["performance_task_percentage"], 88.0)
        self.assertEqual(prepared[0]["summative_test_percentage"], 87.2)
        self.assertEqual(prepared[0]["initial_grade"], 88.16)
        self.assertEqual(prepared[0]["term_grade"], 92)
        self.assertEqual(prepared[1]["student_id"], "stu-002")
        self.assertEqual(prepared[1]["term"], 2)

    # ------------------------------------------------------------------
    # Test Case 2: Existing Record Validation
    # ------------------------------------------------------------------
    def test_tc2_existing_record_validation(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="stu-001", subject_id="sub-math4", term=1),
            make_transformed_record(student_id="stu-001", subject_id="sub-math4", term=2),
            make_transformed_record(student_id="stu-002", subject_id="sub-math4", term=1),
        ])

        mock_db = MagicMock()
        # Simulate that stu-001 Term 1 and stu-002 Term 1 already exist in the target DB
        mock_db.fetch_existing_keys.return_value = [
            ("stu-001", "sub-math4", 1),
            ("stu-002", "sub-math4", 1),
        ]

        result = validate_existing_records(prepared, mock_db)

        mock_db.fetch_existing_keys.assert_called_once()
        self.assertEqual(len(result["existing_records"]), 2)
        self.assertEqual(len(result["eligible_records"]), 1)
        self.assertEqual(result["eligible_records"][0]["student_id"], "stu-001")
        self.assertEqual(result["eligible_records"][0]["term"], 2)

    # ------------------------------------------------------------------
    # Test Case 3: New Record Identification
    # ------------------------------------------------------------------
    def test_tc3_new_record_identification(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="stu-010", subject_id="sub-sci4", term=1),
            make_transformed_record(student_id="stu-011", subject_id="sub-sci4", term=1),
        ])

        mock_db = MagicMock()
        # Simulate target DB containing unrelated existing records
        mock_db.fetch_existing_keys.return_value = [
            ("stu-999", "sub-eng6", 3),
            ("stu-888", "sub-fil6", 2),
        ]

        new_records = identify_new_records(prepared, mock_db)

        mock_db.fetch_existing_keys.assert_called_once()
        self.assertEqual(len(new_records), 2)
        returned_ids = {r["student_id"] for r in new_records}
        self.assertEqual(returned_ids, {"stu-010", "stu-011"})
        self.assertNotIn("stu-999", returned_ids)
        self.assertNotIn("stu-888", returned_ids)

    # ------------------------------------------------------------------
    # Test Case 4: Database Connection Error Handling
    # ------------------------------------------------------------------
    def test_tc4_database_connection_error_handling(self):
        transformed_dataset = [make_transformed_record()]
        mock_db = MagicMock()

        def failing_connector():
            raise ConnectionError("Unable to reach target PostgreSQL server at host:5432")

        response = run_loading_pipeline(
            db_connector=failing_connector,
            transformed_records=transformed_dataset,
            batch_id="BATCH_CONN_ERR",
        )

        self.assertEqual(response["status"], "FAILED")
        self.assertEqual(response["error_type"], "CONNECTION_ERROR")
        self.assertIn("Unable to reach target PostgreSQL server", response["error_message"])
        self.assertEqual(response["records_inserted"], 0)
        # Confirm no insertion was ever attempted
        mock_db.insert_records.assert_not_called()
        mock_db.commit.assert_not_called()

    # ------------------------------------------------------------------
    # Test Case 5: Data Integrity Validation
    # ------------------------------------------------------------------
    def test_tc5_data_integrity_validation(self):
        valid_rec = make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=1)
        duplicate_pk_rec = make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=1)
        missing_field_rec = make_transformed_record(student_id=None, subject_id="sub-math4", section_id="sec-4a", term=2)
        invalid_fk_rec = make_transformed_record(student_id="stu-002", subject_id="sub-UNKNOWN", section_id="sec-4a", term=3)

        prepared = prepare_records_for_loading([
            valid_rec,
            duplicate_pk_rec,
            missing_field_rec,
            invalid_fk_rec,
        ])

        result = validate_data_integrity(
            prepared,
            valid_student_ids={"stu-001", "stu-002"},
            valid_subject_ids={"sub-math4"},
            valid_section_ids={"sec-4a"},
        )

        self.assertFalse(result["valid"])
        self.assertEqual(len(result["eligible_records"]), 1)
        self.assertEqual(result["eligible_records"][0]["student_id"], "stu-001")
        self.assertEqual(len(result["invalid_records"]), 3)

        combined_errors = " ".join(result["errors"])
        self.assertIn("duplicate primary key", combined_errors)
        self.assertIn("missing required field 'student_id'", combined_errors)
        self.assertIn("invalid foreign key subject_id 'sub-UNKNOWN'", combined_errors)

    # ------------------------------------------------------------------
    # Test Case 6: Successful Loading Validation
    # ------------------------------------------------------------------
    def test_tc6_successful_loading_validation(self):
        transformed_dataset = [
            make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=1),
            make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=2),
            make_transformed_record(student_id="stu-001", subject_id="sub-math4", section_id="sec-4a", term=3),
        ]

        result = validate_records_for_loading(
            transformed_dataset,
            batch_id="BATCH_VALID_001",
            valid_student_ids={"stu-001"},
            valid_subject_ids={"sub-math4"},
            valid_section_ids={"sec-4a"},
        )

        self.assertTrue(result["valid"])
        self.assertEqual(result["errors"], [])
        self.assertEqual(result["invalid_records"], [])
        self.assertEqual(len(result["eligible_records"]), 3)

    # ------------------------------------------------------------------
    # Test Case 7: Loading Failure Handling (Mocked Rollback, No Real DB)
    # ------------------------------------------------------------------
    def test_tc7_loading_failure_handling_calls_rollback(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="stu-001", term=1),
        ])

        mock_db = MagicMock()
        mock_db.insert_records.side_effect = RuntimeError("UNIQUE constraint failed: term_grade_results.pk")

        response = execute_database_load(mock_db, prepared)

        self.assertEqual(response["status"], "FAILED")
        self.assertEqual(response["records_inserted"], 0)
        self.assertTrue(response["rolled_back"])
        self.assertEqual(response["error_type"], "RuntimeError")
        self.assertIn("UNIQUE constraint failed", response["error_message"])
        mock_db.insert_records.assert_called_once_with(prepared)
        mock_db.rollback.assert_called_once()
        mock_db.commit.assert_not_called()

    # ------------------------------------------------------------------
    # Test Case 8: Successful Database Insertion (Mocked, No Real DB Write)
    # ------------------------------------------------------------------
    def test_tc8_successful_database_insertion_mocked(self):
        transformed_dataset = [
            make_transformed_record(student_id="stu-001", term=1),
            make_transformed_record(student_id="stu-002", term=1),
        ]
        expected_prepared = prepare_records_for_loading(transformed_dataset, batch_id="BATCH_INSERT_OK")

        mock_db = MagicMock()
        mock_db.fetch_existing_keys.return_value = []

        response = run_loading_pipeline(
            db_connector=lambda: mock_db,
            transformed_records=transformed_dataset,
            batch_id="BATCH_INSERT_OK",
        )

        self.assertEqual(response["status"], "SUCCESS")
        self.assertEqual(response["records_inserted"], 2)
        self.assertFalse(response["rolled_back"])
        self.assertIsNone(response["error_message"])
        mock_db.insert_records.assert_called_once_with(expected_prepared)
        mock_db.commit.assert_called_once()
        mock_db.rollback.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
