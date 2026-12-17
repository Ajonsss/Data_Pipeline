# Author: Gonzales, Angel Bert M.
# Date: 2026-12-15
# Test Suite: Loading
# Description: Unit tests for Stage 3 loading preparation, record validation, and connection error handling (Cases 1-4).

"""IT 414 SQA Unit Tests — Member 3: Loading Unit Test Part 1 (Cases 1–4 of 8).

Author: Gonzales, Angel Bert M.

Covers Loading questions 1–4 on the IT 414 SQA Final Exam rubric:
  1. Valid records prepared to match target database structure
  2. Existing records identified and excluded from insertion
  3. Only new records returned as eligible for insertion
  4. Database connection failure returns error and no insert is attempted

Run directly:
    uv run --no-sync python tests/test_sqa_member3_loading_part1.py
"""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

os.environ["EDULITE_DISABLE_PREFECT"] = "1"

PIPELINE_SRC = Path(__file__).resolve().parents[1] / "src" / "pipeline"
if str(PIPELINE_SRC) not in sys.path:
    sys.path.insert(0, str(PIPELINE_SRC))

from loading import (  # noqa: E402
    TARGET_COLUMNS,
    handle_database_connection,
    identify_new_records,
    prepare_records_for_loading,
    validate_existing_records,
)


def make_transformed_record(
    *,
    student_id: str = "STU_001",
    student_name: str = "Juan Dela Cruz",
    grade_level: int = 1,
    section_id: str = "SEC_001",
    section_name: str = "Section 1",
    subject_id: str = "SUB_001",
    subject_name: str = "Mathematics",
    term: int = 1,
    status: str = "COMPLETE",
    ww: float = 85.0,
    pt: float = 90.0,
    st: float = 88.0,
    initial_grade: float = 88.4,
    term_grade: int = 92,
    term_grade_status: str = "COMPLETE",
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
        "status": status,
        "components": {
            "written_work": {"percentage": ww},
            "performance_task": {"percentage": pt},
            "summative_test": {"component_percentage": st},
        },
        "initial_grade": initial_grade,
        "term_grade": term_grade,
        "term_grade_status": term_grade_status,
    }


class TestMember3LoadingPart1(unittest.TestCase):
    """Member 3 — Loading Unit Tests (Cases 1–4)."""

    # Loading SQA 1: Successful Data Preparation for Loading
    def test_case_1_successful_data_preparation_for_loading(self):
        raw_dataset = [
            make_transformed_record(student_id="STU_001", term=1),
            make_transformed_record(student_id="STU_002", term=2, ww=92.0, pt=88.0, st=91.0),
        ]
        prepared = prepare_records_for_loading(raw_dataset, batch_id="BATCH_M3_001")

        self.assertEqual(len(prepared), 2)
        for row in prepared:
            self.assertEqual(tuple(row.keys()), TARGET_COLUMNS)
            self.assertEqual(row["batch_id"], "BATCH_M3_001")
        self.assertEqual(prepared[0]["written_work_percentage"], 85.0)
        self.assertEqual(prepared[0]["performance_task_percentage"], 90.0)
        self.assertEqual(prepared[0]["summative_test_percentage"], 88.0)

    # Loading SQA 2: Existing Record Validation
    def test_case_2_existing_record_validation(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", term=1),
            make_transformed_record(student_id="STU_002", subject_id="SUB_001", term=1),
            make_transformed_record(student_id="STU_003", subject_id="SUB_001", term=1),
        ], batch_id="BATCH_M3_002")

        mock_db = MagicMock()
        mock_db.fetch_existing_keys.return_value = {
            ("STU_001", "SUB_001", 1),
            ("STU_002", "SUB_001", 1),
        }

        result = validate_existing_records(prepared, mock_db)

        mock_db.fetch_existing_keys.assert_called_once()
        self.assertEqual(len(result["existing_records"]), 2)
        self.assertEqual(len(result["eligible_records"]), 1)
        self.assertEqual(result["eligible_records"][0]["student_id"], "STU_003")

    # Loading SQA 3: New Record Identification
    def test_case_3_new_record_identification(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_010", subject_id="SUB_001", term=1),
            make_transformed_record(student_id="STU_011", subject_id="SUB_001", term=2),
        ], batch_id="BATCH_M3_003")

        mock_db = MagicMock()
        mock_db.fetch_existing_keys.return_value = {
            ("STU_999", "SUB_001", 1),
            ("STU_888", "SUB_002", 3),
        }

        new_records = identify_new_records(prepared, mock_db)

        mock_db.fetch_existing_keys.assert_called_once()
        returned_ids = [r["student_id"] for r in new_records]
        self.assertEqual(returned_ids, ["STU_010", "STU_011"])
        self.assertNotIn("STU_999", returned_ids)
        self.assertNotIn("STU_888", returned_ids)

    # Loading SQA 4: Database Connection Error Handling
    def test_case_4_database_connection_error_handling(self):
        prepared = prepare_records_for_loading([make_transformed_record()], batch_id="BATCH_M3_004")

        def failing_connector():
            raise ConnectionError("Simulated target database connection timeout")

        with patch("loading.execute_database_load") as mock_execute_load:
            response = handle_database_connection(failing_connector, prepared)

        self.assertEqual(response["status"], "FAILED")
        self.assertEqual(response["error_type"], "CONNECTION_ERROR")
        self.assertIn("connection timeout", response["error_message"])
        self.assertEqual(response["records_inserted"], 0)
        mock_execute_load.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
