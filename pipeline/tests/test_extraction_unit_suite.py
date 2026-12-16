# Author: Andrae I. Ajon
# Date: 2026-12-16
# Test Suite: Extraction
# Description: Mocked unit tests for all five Extraction SQA test cases.

from __future__ import annotations

import os
os.environ["EDULITE_DISABLE_PREFECT"] = "1"  # Disable Prefect orchestration during isolated unit tests.

from copy import deepcopy
from datetime import datetime, timezone
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src" / "pipeline"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import extraction
# get_data.py loads .env at import time; mock that side effect for a fully isolated test.
with patch("dotenv.load_dotenv"):
    import get_data


class TestExtractionUnitSuite(unittest.TestCase):
    """Extraction TC1–TC5; no MongoDB, Prefect, real raw files or target DB."""

    def test_case_1_successful_data_retrieval(self):
        """TC1: mocked MongoDB retrieval preserves the values of five collections."""
        source = {
            "students": [{"_id": "stu-1", "name": "Learner One", "grade": 4, "sectionId": "sec-1"}],
            "sections": [{"_id": "sec-1", "name": "Section A"}],
            "subjects": [{"_id": "sub-1", "name": "Math"}],
            "assessments": [{"_id": "ass-1", "name": "Quiz", "subjectId": "sub-1", "totalItems": 10}],
            "assessmentScores": [{"_id": "sc-1", "studentId": "stu-1", "assessmentId": "ass-1", "score": 0}],
        }
        unchanged = deepcopy(source)
        connection = MagicMock()
        connection.__enter__.return_value = connection
        database = MagicMock()
        database.list_collection_names.return_value = list(source)
        database.__getitem__.side_effect = lambda name: MagicMock(find=MagicMock(return_value=deepcopy(source[name])))
        connection.__getitem__.return_value = database

        fake_tmp = MagicMock()
        fake_tmp.__enter__.return_value = "/mocked/staging"
        staging_dir = MagicMock()
        fake_staging_file = MagicMock()
        staging_dir.__truediv__.return_value = fake_staging_file

        with patch.object(get_data, "MongoClient", return_value=connection) as mock_client, \
             patch.object(get_data, "Path", return_value=staging_dir), \
             patch.object(get_data.tempfile, "TemporaryDirectory", return_value=fake_tmp), \
             patch.object(get_data, "OUTPUT_DIR", MagicMock()), \
             patch.dict(get_data.os.environ, {"MONGO_URI": "mongodb://mocked", "MONGO_DATABASE": "mock_db"}), \
             patch("builtins.print"):
            outcome = get_data.get_data()

        self.assertIsNone(outcome)  # This function writes snapshots; it has no return value.
        mock_client.assert_called_once()
        connection.admin.command.assert_called_once_with("ping")
        self.assertEqual(database.__getitem__.call_count, len(source))
        self.assertEqual(fake_staging_file.write_text.call_count, len(source))
        self.assertEqual(fake_staging_file.replace.call_count, len(source))
        self.assertEqual(source, unchanged, "Extraction must not mutate the source records")
        written = [call.args[0] for call in fake_staging_file.write_text.call_args_list]
        self.assertEqual(len(written), len(get_data.COLLECTIONS))
        for collection_name, serialized in zip(get_data.COLLECTIONS, written):
            self.assertEqual(get_data.json_util.loads(serialized), source[collection_name])

    def test_case_2_data_completeness_validation(self):
        """TC2: score-missing boundary checks: below, exactly at, above 0.3%."""
        for missing_count, should_pass in ((2, True), (3, True), (4, False)):
            with self.subTest(missing_records=missing_count, threshold="0.3%"):
                scores = [
                    {"_id": f"score-{i}", "studentId": "stu", "assessmentId": "ass", "score": 3}
                    for i in range(1000)
                ]
                for i in range(missing_count):
                    scores[i]["score"] = None
                validation = extraction.validate_records("assessmentScores", scores)
                self.assertEqual(validation["invalid_record_count"], missing_count)
                self.assertEqual(validation["missing_field_count"], missing_count)
                self.assertEqual(
                    extraction.collection_passes_threshold(
                        "assessmentScores", validation["invalid_record_count"], len(scores)
                    ),
                    should_pass,
                )
        self.assertFalse(extraction.collection_passes_threshold("students", 1, 1000))

        # Verify the actual Extraction acceptance stage gives a FAILED response,
        # writes the failure reason in its mocked log, and does NOT publish handover.
        def synthetic_result(name, run_id):
            is_scores = name == "assessmentScores"
            return {
                "pipeline_run_id": run_id,
                "table_or_file_name": name,
                "extraction_status": "FAILED",  # stage overwrites this status
                "records_read": 1000 if is_scores else 1,
                "records_extracted": 1000 if is_scores else 1,
                "records_rejected": 4 if is_scores else 0,
                "error_message": None,
                "warning_message": None,
                "validation_results": {
                    "extraction_completed": True,
                    "missing_field_count": 4 if is_scores else 0,
                    "missing_required_records_count": 4 if is_scores else 0,
                    "missing_required_fields_by_name": {"score": 4} if is_scores else {},
                    "missing_identifier_count": 0,
                    "duplicate_id_count": 0,
                    "invalid_structure_count": 0,
                    "invalid_record_count": 4 if is_scores else 0,
                },
            }
        with patch.object(extraction, "extract_collection", side_effect=synthetic_result), \
             patch.object(extraction, "create_validated_handover") as approved_handover, \
             patch.object(extraction, "create_failed_extraction_quarantine", return_value=Path("/mocked/quarantine")) as quarantine, \
             patch.object(extraction, "write_log") as log, \
             patch("builtins.print"):
            self.assertFalse(extraction.validate_local_json())
        approved_handover.assert_not_called()
        quarantine.assert_called_once()
        summary = [c.args[0] for c in log.call_args_list if c.args[0].get("table_or_file_name") == "PIPELINE_SUMMARY"]
        self.assertEqual(len(summary), 1)
        self.assertEqual(summary[0]["extraction_status"], "FAILED")
        self.assertIn("0.3%", summary[0]["error_message"])
        self.assertFalse(summary[0]["validation_results"]["all_collection_checks_passed"])

    def test_case_3_data_consistency_validation(self):
        """TC3: a datetime used as a student ID is not a valid identifier."""
        bad = [{
            "_id": datetime(2026, 12, 1, tzinfo=timezone.utc),
            "name": "Learner One", "grade": 4, "sectionId": "sec-1",
        }]
        validation = extraction.validate_records("students", bad)
        self.assertEqual(validation["invalid_record_count"], 1)
        self.assertFalse(validation.get("identifier_types_valid", True))
        self.assertEqual(validation.get("invalid_identifier_type_count"), 1)
        self.assertEqual(validation.get("invalid_identifier_types_by_name", {}).get("_id"), 1)
        self.assertFalse(extraction.collection_passes_threshold("students", 1, len(bad)))

    def test_case_4_successful_extraction_with_valid_data(self):
        """TC4: complete, unique, consistent student records pass validation."""
        good = [
            {"_id": "stu-1", "name": "A", "grade": 4, "sectionId": "sec-1"},
            {"_id": "stu-2", "name": "B", "grade": 5, "sectionId": "sec-2"},
        ]
        before = deepcopy(good)
        validation = extraction.validate_records("students", good)
        self.assertTrue(validation["required_fields_present"])
        self.assertTrue(validation["required_identifiers_present"])
        self.assertTrue(validation["primary_key_unique"])
        self.assertTrue(validation["record_structure_valid"])
        self.assertEqual(validation["invalid_record_count"], 0)
        self.assertTrue(extraction.collection_passes_threshold("students", 0, len(good)))
        self.assertEqual(good, before)

    def test_case_5_empty_source_data_validation(self):
        """TC5: an empty required students collection must fail Extraction."""
        mocked_file = MagicMock()
        mocked_file.is_file.return_value = True
        mocked_file.read_bytes.return_value = b"[]"
        mocked_dir = MagicMock()
        mocked_dir.__truediv__.return_value = mocked_file
        with patch.object(extraction, "OUTPUT_DIR", mocked_dir):
            result = extraction.extract_collection("students", "EXT_MOCK")
        self.assertFalse(result["validation_results"].get("extraction_completed", False))
        self.assertEqual(result["records_read"], 0)
        self.assertIn("empty", (result["error_message"] or "").lower())
        mocked_file.read_bytes.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
