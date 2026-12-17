# Author: Robiso, Krenz Gerome
# Date: 2026-12-15
# Test Suite: Loading
# Description: Unit tests for Stage 3 loading data integrity, validation, rollback, and mocked insertion (Cases 5-8).

"""IT 414 SQA Unit Tests — Member 4: Loading Unit Test Part 2 (Cases 5–8 of 8).

Author: Robiso, Krenz Gerome

Covers Loading questions 5–8 on the IT 414 SQA Final Exam rubric:
  5. Records breaking target constraints return errors and are excluded from insertion
  6. All valid records pass and are returned as eligible for insertion
  7. Insertion failure returns expected error and calls rollback when required
  8. Mocked insert receives expected records and a success response is returned

Run directly:
    uv run --no-sync python tests/test_sqa_member4_loading_part2.py
"""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

os.environ["EDULITE_DISABLE_PREFECT"] = "1"

PIPELINE_SRC = Path(__file__).resolve().parents[1] / "src" / "pipeline"
if str(PIPELINE_SRC) not in sys.path:
    sys.path.insert(0, str(PIPELINE_SRC))

from loading import (  # noqa: E402
    execute_database_load,
    prepare_records_for_loading,
    validate_data_integrity,
    validate_records_for_loading,
)


def make_transformed_record(
    *,
    student_id: str | None = "STU_001",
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


class TestMember4LoadingPart2(unittest.TestCase):
    """Member 4 — Loading Unit Tests (Cases 5–8)."""

    # Loading SQA 5: Data Integrity Validation
    def test_case_5_data_integrity_validation(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=1),
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=1),  # Duplicate PK
            make_transformed_record(student_id=None, subject_id="SUB_001", section_id="SEC_001", term=2),       # Missing required field
            make_transformed_record(student_id="STU_002", subject_id="SUB_BAD", section_id="SEC_001", term=1),  # Invalid FK
        ], batch_id="BATCH_M4_005")

        result = validate_data_integrity(
            prepared,
            valid_student_ids={"STU_001", "STU_002"},
            valid_section_ids={"SEC_001"},
            valid_subject_ids={"SUB_001"},
        )

        self.assertFalse(result["valid"])
        self.assertEqual(len(result["invalid_records"]), 3)
        self.assertEqual(result["eligible_records"], [])
        error_text = " ".join(result["errors"]).lower()
        self.assertIn("duplicate", error_text)
        self.assertIn("student_id", error_text)
        self.assertIn("invalid foreign key", error_text)

    # Loading SQA 6: Successful Loading Validation
    def test_case_6_successful_loading_validation(self):
        transformed = [
            make_transformed_record(student_id="STU_001", subject_id="SUB_001", section_id="SEC_001", term=1),
            make_transformed_record(student_id="STU_002", subject_id="SUB_001", section_id="SEC_001", term=2),
        ]

        result = validate_records_for_loading(
            transformed,
            batch_id="BATCH_M4_006",
            valid_student_ids={"STU_001", "STU_002"},
            valid_section_ids={"SEC_001"},
            valid_subject_ids={"SUB_001"},
        )

        self.assertTrue(result["valid"])
        self.assertEqual(result["errors"], [])
        self.assertEqual(len(result["eligible_records"]), 2)
        self.assertEqual([r["student_id"] for r in result["eligible_records"]], ["STU_001", "STU_002"])

    # Loading SQA 7: Loading Failure Handling
    def test_case_7_loading_failure_handling(self):
        prepared = prepare_records_for_loading([make_transformed_record()], batch_id="BATCH_M4_007")
        mock_db = MagicMock()
        mock_db.insert_records.side_effect = RuntimeError("Simulated constraint violation during insert")

        response = execute_database_load(mock_db, prepared)

        self.assertEqual(response["status"], "FAILED")
        self.assertEqual(response["error_type"], "RuntimeError")
        self.assertIn("constraint violation", response["error_message"])
        self.assertEqual(response["records_inserted"], 0)
        self.assertTrue(response["rolled_back"])
        mock_db.rollback.assert_called_once()
        mock_db.commit.assert_not_called()

    # Loading SQA 8: Successful Database Insertion
    def test_case_8_successful_database_insertion(self):
        prepared = prepare_records_for_loading([
            make_transformed_record(student_id="STU_001", term=1),
            make_transformed_record(student_id="STU_002", term=1),
        ], batch_id="BATCH_M4_008")
        mock_db = MagicMock()
        mock_db.insert_records.return_value = len(prepared)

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
