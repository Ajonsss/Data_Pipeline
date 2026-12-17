# Author: Ajon, Andrae
# Date: 2026-12-15
# Test Suite: Extraction
# Description: Unit tests for the extraction functions of the ETL pipeline (Cases 1-5).

"""IT 414 SQA Unit Tests — Member 1: Extraction Unit Test (5 / 5 Items).

Author: Ajon, Andrae

Covers all 5 Extraction questions on the IT 414 SQA Final Exam rubric:
  1. Valid mocked records returned as expected, original values unchanged
  2. Data exceeding missing-value threshold returns completeness error
  3. Inconsistent values (dates in ID field) return validation error
  4. Valid, complete, consistent data passes all validations without errors
  5. Empty source identified and returns appropriate response when records are required

Run directly:
    uv run --no-sync python tests/test_sqa_member1_extraction.py
"""

from __future__ import annotations

import copy
import os
import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

os.environ["EDULITE_DISABLE_PREFECT"] = "1"

PIPELINE_SRC = Path(__file__).resolve().parents[1] / "src" / "pipeline"
if str(PIPELINE_SRC) not in sys.path:
    sys.path.insert(0, str(PIPELINE_SRC))

from extraction import evaluate_extraction_records, extract_collection  # noqa: E402


def make_valid_students():
    return [
        {"_id": "STU_001", "name": "Juan Dela Cruz", "grade": 1, "sectionId": "SEC_001"},
        {"_id": "STU_002", "name": "Maria Santos", "grade": 2, "sectionId": "SEC_002"},
    ]


def make_valid_scores(count: int = 10):
    return [
        {
            "_id": f"SCR_{idx:03d}",
            "studentId": f"STU_{(idx % 2) + 1:03d}",
            "assessmentId": "ASM_001",
            "score": 18,
        }
        for idx in range(1, count + 1)
    ]


class TestMember1Extraction(unittest.TestCase):
    """Member 1 — Extraction Unit Tests (5/5)."""

    def test_e1_valid_mocked_records_returned_unchanged(self):
        mocked_records = make_valid_students()
        original_snapshot = copy.deepcopy(mocked_records)

        result = evaluate_extraction_records("students", mocked_records)

        self.assertEqual(result["status"], "SUCCESS")
        self.assertIsNone(result["error_type"])
        self.assertIsNone(result["error_message"])
        self.assertEqual(result["records_read"], 2)
        self.assertEqual(result["records"], original_snapshot)
        self.assertEqual(mocked_records, original_snapshot)

    def test_e2_missing_value_threshold_returns_completeness_error(self):
        strict_bad = [
            {"_id": "STU_001", "name": None, "grade": 1, "sectionId": "SEC_001"},
            {"_id": "STU_002", "name": "Maria Santos", "grade": 2, "sectionId": "SEC_002"},
        ]
        strict_result = evaluate_extraction_records("students", strict_bad)
        self.assertEqual(strict_result["status"], "FAILED")
        self.assertEqual(strict_result["error_type"], "COMPLETENESS_ERROR")
        self.assertIn("Completeness error", strict_result["error_message"])
        self.assertGreater(strict_result["validation_results"]["missing_field_count"], 0)
        self.assertEqual(strict_result["records"], [])

        scores_bad = make_valid_scores(10)
        scores_bad[0]["score"] = None
        scores_result = evaluate_extraction_records("assessmentScores", scores_bad)
        self.assertEqual(scores_result["status"], "FAILED")
        self.assertEqual(scores_result["error_type"], "COMPLETENESS_ERROR")
        self.assertEqual(scores_result["validation_results"]["missing_field_count"], 1)

    def test_e3_date_in_id_field_returns_validation_error(self):
        inconsistent_records = [
            {"_id": "2026-12-07", "name": "Juan Dela Cruz", "grade": 1, "sectionId": "SEC_001"},
            {
                "_id": "STU_002",
                "name": "Maria Santos",
                "grade": 2,
                "sectionId": datetime(2026, 12, 7, tzinfo=timezone.utc),
            },
            {"_id": date(2026, 12, 7), "name": "Pedro Reyes", "grade": 3, "sectionId": "12/07/2026"},
        ]

        result = evaluate_extraction_records("students", inconsistent_records)

        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["error_type"], "VALIDATION_ERROR")
        self.assertIn("inconsistent identifier", result["error_message"].lower())
        self.assertFalse(result["validation_results"]["identifiers_consistent"])
        self.assertGreaterEqual(result["validation_results"]["invalid_identifier_count"], 4)
        self.assertEqual(result["records"], [])

    def test_e4_valid_complete_consistent_data_passes(self):
        datasets = {
            "sections": [{"_id": "SEC_001", "name": "Section 1"}],
            "subjects": [{"_id": "SUB_001", "name": "Mathematics"}],
            "students": make_valid_students(),
            "assessments": [
                {"_id": "ASM_001", "name": "Quiz 1", "subjectId": "SUB_001", "totalItems": 20}
            ],
            "assessmentScores": make_valid_scores(5),
        }

        for collection_name, records in datasets.items():
            result = evaluate_extraction_records(collection_name, records)
            self.assertEqual(result["status"], "SUCCESS", msg=f"Failed on {collection_name}")
            self.assertEqual(result["records_rejected"], 0)
            self.assertIsNone(result["error_message"])
            val = result["validation_results"]
            self.assertTrue(val["required_fields_present"])
            self.assertTrue(val["required_identifiers_present"])
            self.assertTrue(val["identifiers_consistent"])
            self.assertTrue(val["primary_key_unique"])
            self.assertTrue(val["record_structure_valid"])
            self.assertFalse(val["empty_source"])

    def test_e5_empty_source_returns_required_records_error(self):
        result = evaluate_extraction_records("students", [], require_records=True)

        self.assertEqual(result["status"], "FAILED")
        self.assertTrue(result["empty_source"])
        self.assertEqual(result["error_type"], "EMPTY_SOURCE")
        self.assertIn("Empty source", result["error_message"])
        self.assertEqual(result["records"], [])

        with patch.object(Path, "is_file", return_value=True), patch.object(
            Path, "read_bytes", return_value=b"[]"
        ):
            meta = extract_collection("students", "EXT_UNIT_EMPTY_001")
        self.assertEqual(meta["extraction_status"], "FAILED")
        self.assertTrue(meta["validation_results"].get("empty_source"))
        self.assertIn("Empty source", meta["error_message"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
