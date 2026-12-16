# Author: Marc Loyd P. Bautista
# Date: 2026-12-16
# Test Suite: Transformation
# Description: Mocked unit tests for all six Transformation SQA test cases.

from __future__ import annotations

import os
os.environ["EDULITE_DISABLE_PREFECT"] = "1"  # Disable Prefect orchestration during isolated unit tests.

from collections import defaultdict
from copy import deepcopy
from decimal import Decimal
import sys
import unittest
from pathlib import Path
from unittest.mock import call, patch

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src" / "pipeline"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import transformation as transform
import data_cleaning as cleaner


class TestTransformationUnitSuite(unittest.TestCase):
    """Transformation TC1–TC6; every I/O boundary is mocked."""

    @staticmethod
    def student():
        return {"_id": "stu-1", "name": "Student One", "grade": 4,
                "sectionId": "sec-1", "subjectIds": ["sub-1"], "ownerId": "teacher-1"}

    @staticmethod
    def subject():
        return {"_id": "sub-1", "name": "Mathematics", "ownerId": "teacher-1"}

    @staticmethod
    def assessment(assessment_id="ass-1", category="written_work", term=1, sequence=None):
        result = {"_id": assessment_id, "name": assessment_id,
                  "subjectId": "sub-1", "ownerId": "teacher-1",
                  "totalItems": 10, "category": category, "term": term}
        if sequence is not None:
            result["sequence"] = sequence
        return result

    @staticmethod
    def score(assessment_id, value, score_id=None):
        return {"_id": score_id or f"score-{assessment_id}", "studentId": "stu-1",
                "assessmentId": assessment_id, "ownerId": "teacher-1", "score": value}

    def test_case_1_successful_data_transformation(self):
        """TC1: transform_data computes 20/50/30 weights and 3 terms from mocked inputs."""
        # Each term: WW 80%, PT 90%, Summative 70%/80%/100% -> 85%.
        # Initial grade = 80*.20 + 90*.50 + 85*.30 = 86.50.
        assessments, scores = [], []
        entries = [
            ("ww", "written_work", None, 8),
            ("pt", "performance_task", None, 9),
            ("st1", "summative_test", 1, 7),
            ("st2", "summative_test", 2, 8),
            ("exam", "term_exam", 1, 10),
        ]
        for term in (1, 2, 3):
            for suffix, category, sequence, value in entries:
                aid = f"ass-{term}-{suffix}"
                assessments.append(self.assessment(aid, category, term, sequence))
                scores.append(self.score(aid, value))
        cleaned = {
            "students": [self.student()],
            "sections": [{"_id": "sec-1", "name": "A"}],
            "subjects": [self.subject()],
            "assessments": assessments,
            "assessmentScores": scores,
        }
        before = deepcopy(cleaned)
        valid = {"status": "SUCCESS", "checks": {"outputs": True},
                 "checks_passed": 1, "checks_failed": 0}
        ranges = [(Decimal("0"), Decimal("100"), 90)]
        with patch.object(transform, "ensure_directories") as mkdir_mock, \
             patch.object(transform, "load_cleaned_data", return_value=cleaned), \
             patch.object(transform, "load_transmutation_table", return_value=ranges), \
             patch.object(transform, "get_parent_run_id", return_value="EXT_MOCK"), \
             patch.object(transform, "write_json") as write_mock, \
             patch.object(transform, "write_log") as log_mock, \
             patch.object(transform, "write_quarantine_record") as quarantine_mock, \
             patch.object(transform, "validate_transformation_outputs", return_value=valid), \
             patch.object(transform, "print_counter_report"):
            metadata = transform.transform_data()

        self.assertEqual(metadata["status"], "SUCCESS")
        self.assertEqual((metadata["records_read"], metadata["records_output"], metadata["records_rejected"]), (3, 3, 0))
        self.assertEqual(metadata["parent_run_id"], "EXT_MOCK")
        self.assertEqual(write_mock.call_count, 3)
        outputs = {invocation.args[0].name: invocation.args[1] for invocation in write_mock.call_args_list}
        self.assertEqual(set(outputs), set(transform.OUTPUT_FILES))
        self.assertEqual(len(outputs["student_subject_results.json"]), 1)
        self.assertEqual(len(outputs["term_grade_results.json"]), 3)
        self.assertEqual(outputs["excluded_records.json"], [])
        for row in outputs["term_grade_results.json"]:
            self.assertEqual(row["status"], "COMPLETE")
            self.assertAlmostEqual(row["initial_grade"], 86.50)
            self.assertEqual(row["term_grade"], 90)
        self.assertEqual(outputs["student_subject_results.json"][0]["final_grade"], 90)
        self.assertEqual(cleaned, before, "Transformation must not mutate cleaned input")
        quarantine_mock.assert_not_called()
        mkdir_mock.assert_called_once()
        log_mock.assert_called_once()

    def test_case_2_missing_value_handling(self):
        """TC2: preserve the CURRENT ETL rule (missing -> 0 COMPLETE); real 0 is also complete."""
        student = self.student()
        assessment = self.assessment()
        counters = defaultdict(int)
        with patch.object(transform, "write_quarantine_record") as quarantine_mock:
            self.assertEqual(
                transform.get_student_assessment_score(student, assessment, {}, counters, "BATCH_MOCK"),
                (0, "COMPLETE"),
            )
            self.assertEqual(counters["missing_score_defaulted_to_zero"], 1)
            for missing_value in (None, "", "  "):
                with self.subTest(missing_value=missing_value):
                    lookup = transform.build_score_lookup([self.score("ass-1", missing_value)])
                    self.assertEqual(
                        transform.get_student_assessment_score(student, assessment, lookup, counters, "BATCH_MOCK"),
                        (0, "COMPLETE"),
                    )
            zero = transform.build_score_lookup([self.score("ass-1", 0)])
            self.assertEqual(
                transform.get_student_assessment_score(student, assessment, zero, counters, "BATCH_MOCK"),
                (0.0, "COMPLETE"),
            )
        self.assertEqual(counters["blank_score_defaulted_to_zero"], 3)
        quarantine_mock.assert_not_called()

    def test_case_3_data_type_conversion(self):
        """TC3: numeric strings become numbers without corrupting decimal meaning."""
        self.assertEqual(transform.parse_number(" 15 "), 15.0)
        self.assertEqual(transform.parse_number("2.5"), 2.5)
        self.assertEqual(transform.normalize_integer("02"), 2)
        self.assertEqual(transform.normalize_integer("2.0"), 2)
        self.assertIsNone(transform.normalize_integer("2.5"))
        self.assertIsNone(transform.parse_number("N/A"))
        self.assertIsNone(transform.parse_number(None))
        self.assertIsNone(transform.parse_number(True))

    def test_case_4_data_standardization(self):
        """TC4: categories, terms, sequences, and identifiers normalize consistently."""
        original = self.assessment("ass-1", "  SuMmAtIvE_TeSt  ", " 2 ", "01")
        before = deepcopy(original)
        self.assertEqual(transform.get_assessment_category(original), "summative_test")
        self.assertEqual(transform.get_assessment_term(original), 2)
        self.assertEqual(transform.get_assessment_sequence(original), 1)
        self.assertEqual(transform.mongo_id(123), "123")
        self.assertIsNone(transform.get_assessment_category({"category": "bad-category"}))
        self.assertEqual(original, before)

    def test_case_5_invalid_data_handling(self):
        """TC5: non-numeric and out-of-range assessment scores are quarantined."""
        student, assessment = self.student(), self.assessment()
        for invalid_value in ("NOT_A_NUMBER", -2, 11):
            with self.subTest(score=invalid_value):
                counters = defaultdict(int)
                lookup = transform.build_score_lookup([self.score("ass-1", invalid_value)])
                with patch.object(transform, "write_quarantine_record") as quarantine_mock:
                    actual = transform.get_student_assessment_score(
                        student, assessment, lookup, counters, "BATCH_MOCK"
                    )
                self.assertEqual(actual, (None, "INCOMPLETE"))
                self.assertEqual(counters["invalid_score_records"], 1)
                quarantine_mock.assert_called_once()
                self.assertEqual(quarantine_mock.call_args.kwargs["rule_id"], "TR-008")

    def test_case_6_duplicate_record_handling(self):
        """TC6: two scores for one student-assessment are quarantined, never chosen arbitrarily."""
        duplicate_scores = [
            self.score("ass-1", 3, "score-1"),
            self.score("ass-1", 7, "score-2"),
            self.score("ass-2", 9, "score-3"),
        ]
        lookup = transform.build_score_lookup(duplicate_scores)
        self.assertEqual(len(lookup[("stu-1", "ass-1")]), 2)
        counters = defaultdict(int)
        with patch.object(transform, "write_quarantine_record") as quarantine_mock:
            invalid = transform.get_student_assessment_score(
                self.student(), self.assessment("ass-1"), lookup, counters, "BATCH_MOCK"
            )
            eligible = transform.get_student_assessment_score(
                self.student(), self.assessment("ass-2"), lookup, counters, "BATCH_MOCK"
            )
        self.assertEqual(invalid, (None, "INCOMPLETE"))
        self.assertEqual(eligible, (9.0, "COMPLETE"))
        self.assertEqual(counters["duplicate_score_records"], 1)
        self.assertEqual(quarantine_mock.call_count, 2)
        for invocation in quarantine_mock.call_args_list:
            self.assertEqual(invocation.kwargs["rule_id"], "TR-006")

        # Cleaning also excludes duplicate record IDs before Transformation runs.
        # Assert the eligible cleaned dataset contains no duplicate identifiers.
        duplicated_ids = [
            self.score("ass-1", 3, "score-X"),
            self.score("ass-1", 7, "score-X"),
            self.score("ass-2", 9, "score-Y"),
        ]
        with patch.object(cleaner, "log_rejection") as rejection_log:
            eligible_records, rejected_count = cleaner.clean_collection("assessmentScores", duplicated_ids)
        self.assertEqual(rejected_count, 1)
        self.assertEqual([row["_id"] for row in eligible_records], ["score-X", "score-Y"])
        self.assertEqual(len({row["_id"] for row in eligible_records}), len(eligible_records))
        rejection_log.assert_called_once()
        self.assertIn("Duplicate _id", " ".join(rejection_log.call_args.args[3]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
