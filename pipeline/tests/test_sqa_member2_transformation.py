# Author: Bautista, Marc Loyd
# Date: 2026-12-15
# Test Suite: Transformation
# Description: Unit tests for the transformation and cleaning functions of the ETL pipeline (Cases 1-6).

"""IT 414 SQA Unit Tests — Member 2: Transformation Unit Test (6 / 6 Items).

Author: Bautista, Marc Loyd

Covers all 6 Transformation questions on the IT 414 SQA Final Exam rubric:
  1. Valid records transformed into expected dataset under defined rules
  2. Missing or NULL values handled according to existing ETL rules
  3. Values converted to correct types and formats without changing meaning
  4. Inconsistent formats standardized according to defined rules
  5. Untransformable values identified and return error or marked for quarantine
  6. Duplicates identified and only eligible records returned with no duplicates

Run directly:
    uv run --no-sync python tests/test_sqa_member2_transformation.py
"""

from __future__ import annotations

import os
import sys
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from bson import ObjectId

os.environ["EDULITE_DISABLE_PREFECT"] = "1"

PIPELINE_SRC = Path(__file__).resolve().parents[1] / "src" / "pipeline"
if str(PIPELINE_SRC) not in sys.path:
    sys.path.insert(0, str(PIPELINE_SRC))

import data_cleaning as dc  # noqa: E402
import transformation as tr  # noqa: E402


class TestMember2Transformation(unittest.TestCase):
    """Member 2 — Transformation Unit Tests (6/6)."""

    def test_t1_valid_records_transformed_under_rules(self):
        student = {"_id": "STU_001", "name": "Juan Dela Cruz", "grade": 1, "sectionId": "SEC_001", "ownerId": "OWN_1"}
        ww_assessments = [{"_id": "ASM_WW1", "totalItems": 20, "ownerId": "OWN_1"}]
        pt_assessments = [{"_id": "ASM_PT1", "totalItems": 50, "ownerId": "OWN_1"}]
        scores = [
            {"_id": "SCR_1", "studentId": "STU_001", "assessmentId": "ASM_WW1", "score": 16, "ownerId": "OWN_1"},
            {"_id": "SCR_2", "studentId": "STU_001", "assessmentId": "ASM_PT1", "score": 45, "ownerId": "OWN_1"},
        ]
        lookup = tr.build_score_lookup(scores)
        rules = Counter()

        with patch.object(tr, "write_quarantine_record") as mock_quarantine:
            ww = tr.calculate_category(ww_assessments, student, lookup, rules, "BATCH_T1")
            pt = tr.calculate_category(pt_assessments, student, lookup, rules, "BATCH_T1")
            table = tr.load_transmutation_table()
            initial_grade = tr.rounded(0.20 * ww["percentage"] + 0.50 * pt["percentage"] + 0.30 * 85.0)
            term_grade = tr.transmute_initial_grade(initial_grade, table)
            final_grade = tr.calculate_final_grade([88, 90, 91])

        self.assertEqual(ww["status"], "COMPLETE")
        self.assertEqual(ww["percentage"], 80.0)
        self.assertEqual(pt["status"], "COMPLETE")
        self.assertEqual(pt["percentage"], 90.0)
        self.assertEqual(initial_grade, 86.5)
        self.assertIsInstance(term_grade, int)
        self.assertGreaterEqual(term_grade, 60)
        self.assertLessEqual(term_grade, 100)
        self.assertEqual(final_grade, 90)
        mock_quarantine.assert_not_called()

    def test_t2_missing_and_null_values_handled_per_rules(self):
        student = {"_id": "STU_001", "ownerId": "OWN_1"}
        assessment = {"_id": "ASM_001", "totalItems": 20, "ownerId": "OWN_1"}

        rules_missing = Counter()
        score_missing, status_missing = tr.get_student_assessment_score(
            student, assessment, {}, rules_missing, "BATCH_T2"
        )
        self.assertIsNone(score_missing)
        self.assertEqual(status_missing, "INCOMPLETE")
        self.assertEqual(rules_missing["missing_score_marked_incomplete"], 1)

        rules_blank = Counter()
        blank_lookup = tr.build_score_lookup([
            {"_id": "SCR_1", "studentId": "STU_001", "assessmentId": "ASM_001", "score": None, "ownerId": "OWN_1"}
        ])
        score_blank, status_blank = tr.get_student_assessment_score(
            student, assessment, blank_lookup, rules_blank, "BATCH_T2"
        )
        self.assertIsNone(score_blank)
        self.assertEqual(status_blank, "INCOMPLETE")
        self.assertEqual(rules_blank["blank_score_marked_incomplete"], 1)

        reasons = dc.validate_required_fields("students", {"_id": "STU_001", "name": None, "grade": 1})
        self.assertTrue(any("name" in r for r in reasons))
        self.assertTrue(any("sectionId" in r for r in reasons))

    def test_t3_type_and_format_conversion_preserves_meaning(self):
        oid = ObjectId()
        self.assertEqual(tr.mongo_id(oid), str(oid))
        self.assertEqual(tr.parse_number("18"), 18.0)
        self.assertEqual(tr.parse_number(" 19.5 "), 19.5)
        self.assertEqual(tr.normalize_integer("6"), 6)
        self.assertEqual(tr.normalize_integer("2.0"), 2)
        self.assertIsNone(tr.normalize_integer("2.5"))
        self.assertIsNone(tr.parse_number("NaN"))
        self.assertIsNone(tr.parse_number("inf"))

    def test_t4_inconsistent_formats_standardized(self):
        cleaned_student = dc.clean_name_fields({"_id": "STU_001", "name": "   Juan Dela Cruz   "})
        self.assertEqual(cleaned_student["name"], "Juan Dela Cruz")

        self.assertEqual(tr.get_assessment_category({"category": "  Written_Work  "}), "written_work")
        self.assertEqual(tr.get_assessment_category({"category": "PERFORMANCE_TASK"}), "performance_task")
        self.assertEqual(tr.get_assessment_category({"category": " Summative_Test "}), "summative_test")
        self.assertEqual(tr.get_assessment_category({"category": "Term_Exam"}), "term_exam")
        self.assertIsNone(tr.get_assessment_category({"category": "unknown_category"}))

    def test_t5_untransformable_values_quarantined_or_error(self):
        student = {"_id": "STU_001", "ownerId": "OWN_1"}
        assessment = {"_id": "ASM_001", "totalItems": 20, "ownerId": "OWN_1"}

        for raw_score in ("not-a-number", -5, 25, "NaN"):
            rules = Counter()
            lookup = tr.build_score_lookup([
                {
                    "_id": "SCR_BAD",
                    "studentId": "STU_001",
                    "assessmentId": "ASM_001",
                    "score": raw_score,
                    "ownerId": "OWN_1",
                }
            ])
            with patch.object(tr, "write_quarantine_record") as mock_quarantine:
                score, status = tr.get_student_assessment_score(
                    student, assessment, lookup, rules, "BATCH_T5"
                )
            self.assertIsNone(score)
            self.assertEqual(status, "INCOMPLETE")
            self.assertEqual(rules["invalid_score_records"], 1)
            mock_quarantine.assert_called_once()
            self.assertEqual(mock_quarantine.call_args.kwargs["rule_id"], "TR-008")

    def test_t6_duplicates_identified_and_excluded(self):
        raw_students = [
            {"_id": "STU_001", "name": "Juan Dela Cruz", "grade": 1, "sectionId": "SEC_001"},
            {"_id": "STU_001", "name": "Juan Duplicate", "grade": 1, "sectionId": "SEC_001"},
            {"_id": "STU_002", "name": None, "grade": 2, "sectionId": "SEC_002"},
            {"_id": "STU_002", "name": "Maria Valid", "grade": 2, "sectionId": "SEC_002"},
        ]
        with patch.object(dc, "log_rejection") as mock_reject:
            cleaned, rejected_count = dc.clean_collection("students", raw_students)

        cleaned_ids = [row["_id"] for row in cleaned]
        self.assertEqual(cleaned_ids, ["STU_001", "STU_002"])
        self.assertEqual(len(cleaned_ids), len(set(cleaned_ids)))
        self.assertEqual(rejected_count, 2)
        self.assertEqual(mock_reject.call_count, 2)

        student = {"_id": "STU_001", "ownerId": "OWN_1"}
        assessment = {"_id": "ASM_001", "totalItems": 20, "ownerId": "OWN_1"}
        dup_lookup = tr.build_score_lookup([
            {"_id": "SCR_1", "studentId": "STU_001", "assessmentId": "ASM_001", "score": 15, "ownerId": "OWN_1"},
            {"_id": "SCR_2", "studentId": "STU_001", "assessmentId": "ASM_001", "score": 18, "ownerId": "OWN_1"},
        ])
        rules = Counter()
        with patch.object(tr, "write_quarantine_record") as mock_quarantine:
            score, status = tr.get_student_assessment_score(
                student, assessment, dup_lookup, rules, "BATCH_T6"
            )
        self.assertIsNone(score)
        self.assertEqual(status, "INCOMPLETE")
        self.assertEqual(rules["duplicate_score_records"], 1)
        self.assertEqual(mock_quarantine.call_count, 2)
        self.assertEqual(mock_quarantine.call_args.kwargs["rule_id"], "TR-006")


if __name__ == "__main__":
    unittest.main(verbosity=2)
