"""IT 414 SQA Transformation Unit Test Suite (6 / 6 Rubric Items).

Tests data_cleaning.py and transformation.py rules using mocked inputs and
mocked log/quarantine writers so no real data files or logs are touched.

Run directly:
    uv run --no-sync python -m unittest tests.test_transformation_unit_suite -v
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


class TestTransformationUnitSuite(unittest.TestCase):
    """6 unit tests mapped 1-to-1 to the IT 414 Transformation SQA rubric."""

    # Transformation SQA 1: Valid records transformed into expected dataset under defined rules
    def test_t1_valid_records_transformed_under_rules(self):
        student = {"_id": "STU_001", "name": "Juan Dela Cruz", "grade": 7, "sectionId": "SEC_001", "ownerId": "OWN_1"}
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
            # Weighted Initial Grade: 0.20*80 + 0.50*90 + 0.30*85 = 16 + 45 + 25.5 = 86.5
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

    # Transformation SQA 2: Missing or NULL values handled according to existing ETL rules
    def test_t2_missing_and_null_values_handled_per_rules(self):
        student = {"_id": "STU_001", "ownerId": "OWN_1"}
        assessment = {"_id": "ASM_001", "totalItems": 20, "ownerId": "OWN_1"}

        # Rule A: Missing score lookup marks assessment INCOMPLETE (never defaulted to 0)
        rules_missing = Counter()
        score_missing, status_missing = tr.get_student_assessment_score(
            student, assessment, {}, rules_missing, "BATCH_T2"
        )
        self.assertIsNone(score_missing)
        self.assertEqual(status_missing, "INCOMPLETE")
        self.assertEqual(rules_missing["missing_score_marked_incomplete"], 1)

        # Rule B: Blank/NULL score marks assessment INCOMPLETE (never defaulted to 0)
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

        # Rule C: Missing required fields flagged in data_cleaning
        reasons = dc.validate_required_fields("students", {"_id": "STU_001", "name": None, "grade": 7})
        self.assertTrue(any("name" in r for r in reasons))
        self.assertTrue(any("sectionId" in r for r in reasons))

    # Transformation SQA 3: Values converted to correct types and formats without changing meaning
    def test_t3_type_and_format_conversion_preserves_meaning(self):
        oid = ObjectId()
        self.assertEqual(tr.mongo_id(oid), str(oid))
        self.assertEqual(tr.parse_number("18"), 18.0)
        self.assertEqual(tr.parse_number(" 19.5 "), 19.5)
        self.assertEqual(tr.normalize_integer("7"), 7)
        self.assertEqual(tr.normalize_integer("2.0"), 2)
        self.assertIsNone(tr.normalize_integer("2.5"))
        # Non-finite values must be rejected rather than converted to NaN/Inf
        self.assertIsNone(tr.parse_number("NaN"))
        self.assertIsNone(tr.parse_number("inf"))

    # Transformation SQA 4: Inconsistent formats standardized according to defined rules
    def test_t4_inconsistent_formats_standardized(self):
        cleaned_student = dc.clean_name_fields({"_id": "STU_001", "name": "   Juan Dela Cruz   "})
        self.assertEqual(cleaned_student["name"], "Juan Dela Cruz")

        self.assertEqual(tr.get_assessment_category({"category": "  Written_Work  "}), "written_work")
        self.assertEqual(tr.get_assessment_category({"category": "PERFORMANCE_TASK"}), "performance_task")
        self.assertEqual(tr.get_assessment_category({"category": " Summative_Test "}), "summative_test")
        self.assertEqual(tr.get_assessment_category({"category": "Term_Exam"}), "term_exam")
        self.assertIsNone(tr.get_assessment_category({"category": "unknown_category"}))

    # Transformation SQA 5: Untransformable values identified and return error or marked for quarantine
    def test_t5_untransformable_values_quarantined_or_error(self):
        student = {"_id": "STU_001", "ownerId": "OWN_1"}
        assessment = {"_id": "ASM_001", "totalItems": 20, "ownerId": "OWN_1"}

        bad_scores = ["not-a-number", -5, 25, "NaN"]
        for raw_score in bad_scores:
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
            self.assertIsNone(score, msg=f"Expected None for invalid score {raw_score!r}")
            self.assertEqual(status, "INCOMPLETE")
            self.assertEqual(rules["invalid_score_records"], 1)
            mock_quarantine.assert_called_once()
            self.assertEqual(mock_quarantine.call_args.kwargs["rule_id"], "TR-008")

    # Transformation SQA 6: Duplicates identified and only eligible records returned, with no duplicates
    def test_t6_duplicates_identified_and_excluded(self):
        # Cleaning Rule C-02: duplicate _id rejected; also verify a rejected 1st record does not block a valid 2nd record
        raw_students = [
            {"_id": "STU_001", "name": "Juan Dela Cruz", "grade": 7, "sectionId": "SEC_001"},
            {"_id": "STU_001", "name": "Juan Duplicate", "grade": 7, "sectionId": "SEC_001"},
            {"_id": "STU_002", "name": None, "grade": 7, "sectionId": "SEC_001"},  # invalid 1st
            {"_id": "STU_002", "name": "Maria Valid", "grade": 7, "sectionId": "SEC_001"},  # valid 2nd
        ]
        with patch.object(dc, "log_rejection") as mock_reject:
            cleaned, rejected_count = dc.clean_collection("students", raw_students)

        cleaned_ids = [row["_id"] for row in cleaned]
        self.assertEqual(cleaned_ids, ["STU_001", "STU_002"])
        self.assertEqual(len(cleaned_ids), len(set(cleaned_ids)))
        self.assertEqual(rejected_count, 2)
        self.assertEqual(mock_reject.call_count, 2)

        # Transformation Rule TR-006: duplicate (studentId, assessmentId) score entries quarantined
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
