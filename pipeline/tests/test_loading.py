"""EduLITE Lab 5 — Loading verification against the *current* SQLite loader.

Eight original test-case themes, with additional checks for the current Lab 5
implementation. Uses the real loading.py and Transformation Acceptance verifier,
but ONLY isolated, temporary SQLite databases and synthetic approved manifests.
It does not access MongoDB or the project's reporting database.

Run from the EduLITE project root:
    uv run python -m unittest discover -s tests -p test_loading.py -v
    uv run python tests/test_loading.py
"""

from __future__ import annotations

import importlib
from contextlib import closing
import json
import shutil
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PIPELINE_DIR = PROJECT_ROOT / "src" / "pipeline"
LOADING_SOURCE = PIPELINE_DIR / "loading.py"
ACCEPTANCE_SOURCE = PIPELINE_DIR / "transformation_acceptance.py"


def make_transformed_record(
    student_id: str | None = "stu-001",
    student_name: str | None = "Juan Dela Cruz",
    grade_level: int = 4,
    section_id: str | None = "sec-4a",
    section_name: str | None = "Sampaguita",
    subject_id: str | None = "sub-math4",
    subject_name: str | None = "Mathematics 4",
    term: int = 1,
    ww_pct: float | None = 90.0,
    pt_pct: float | None = 88.0,
    st_pct: float | None = 87.2,
    initial_grade: float | None = 88.16,
    term_grade: int | None = 92,
    status: str = "COMPLETE",
    term_grade_status: str = "COMPLETE",
) -> dict:
    """Synthetic record matching the actual term_grade_results.json schema."""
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
            "written_work": {"status": "COMPLETE", "percentage": ww_pct},
            "performance_task": {"status": "COMPLETE", "percentage": pt_pct},
            "summative_test": {"status": "COMPLETE", "component_percentage": st_pct},
        },
        "initial_grade": initial_grade,
        "term_grade": term_grade,
        "term_grade_status": term_grade_status,
    }


def _identity_decorator(*args, **kwargs):
    """Avoid starting Prefect while testing the real acceptance verifier."""
    if len(args) == 1 and callable(args[0]):
        return args[0]
    return lambda function: function


class TestLoadingSuite(unittest.TestCase):
    """Tests grouped into the original eight Loading verification test cases."""

    @classmethod
    def setUpClass(cls):
        if not LOADING_SOURCE.is_file() or not ACCEPTANCE_SOURCE.is_file():
            raise FileNotFoundError(
                "Install loading.py and transformation_acceptance.py in src/pipeline/ "
                "before running tests from the EduLITE project root."
            )
        prefect_stub = types.ModuleType("prefect")
        prefect_stub.flow = _identity_decorator
        prefect_stub.task = _identity_decorator
        cls._prefect_patch = patch.dict(sys.modules, {"prefect": prefect_stub})
        cls._prefect_patch.start()

    @classmethod
    def tearDownClass(cls):
        cls._prefect_patch.stop()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="edulite_load_test_")
        self.root = Path(self.temp.name)
        scripts = self.root / "src" / "pipeline"
        scripts.mkdir(parents=True)
        shutil.copy2(LOADING_SOURCE, scripts / "loading.py")
        shutil.copy2(ACCEPTANCE_SOURCE, scripts / "transformation_acceptance.py")
        sys.path.insert(0, str(scripts))
        self._previous_modules = {
            name: sys.modules.pop(name, None)
            for name in ("loading", "transformation_acceptance")
        }
        self.loader = importlib.import_module("loading")
        self.database = self.root / "data" / "warehouse" / "testing.sqlite"

    def tearDown(self):
        sys.modules.pop("loading", None)
        sys.modules.pop("transformation_acceptance", None)
        for name, previous in self._previous_modules.items():
            if previous is not None:
                sys.modules[name] = previous
        sys.path.remove(str(self.root / "src" / "pipeline"))
        self.temp.cleanup()

    def write_manifest(
        self,
        *,
        run_id: str = "TRN_TEST1",
        batch_id: str = "BATCH_TEST1",
        rows: list[dict] | None = None,
        decision: str = "APPROVED",
    ) -> Path:
        """Write three preserved handover files plus a realistic acceptance manifest."""
        rows = self.rows() if rows is None else rows
        approved_root = self.root / "data" / "handover" / "approved"
        outputs_dir = approved_root / run_id / "outputs"
        outputs_dir.mkdir(parents=True, exist_ok=True)

        # A student/subject appears once in the summary even across three terms.
        pairs = {}
        for row in rows:
            key = (row.get("student_id"), row.get("subject_id"))
            pairs[key] = {"student_id": key[0], "subject_id": key[1]}
        contents = {
            "term_grade_results.json": rows,
            "student_subject_results.json": list(pairs.values()),
            "excluded_records.json": [],
        }
        manifest = {
            "transformation_run_id": run_id,
            "parent_extraction_run_id": "EXT_TEST",
            "batch_id": batch_id,
            "batch_window": {"start_date": None, "end_date": None},
            "acceptance_decision": decision,
            "pipeline_action": "PROCEED_TO_LOAD" if decision == "APPROVED" else "HOLD_BATCH",
            "record_counts": {"records_output": len(rows)},
            "output_file_checks": {},
            "output_files": [],
        }
        for name, content in contents.items():
            path = outputs_dir / name
            path.write_text(json.dumps(content, ensure_ascii=False), encoding="utf-8")
            manifest["output_files"].append({"filename": name, "path": str(path)})
            manifest["output_file_checks"][name] = {"record_count": len(content)}
        manifest_path = approved_root / f"{run_id}.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        return manifest_path

    def rows(self):
        return [make_transformed_record()]

    def query(self, sql, arguments=()):
        if not self.database.exists():
            self.fail("Expected the temporary reporting database to exist")
        with closing(sqlite3.connect(self.database)) as connection, connection:
            return connection.execute(sql, arguments).fetchall()

    def read_log(self, path):
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]

    # CASE 1 — Successful Data Preparation for Loading
    def test_tc1_preparation_matches_16_target_columns(self):
        """Nested grading percentages are mapped to the exact target schema."""
        original = make_transformed_record()
        rows = self.loader.prepare_records_for_loading([original], "BATCH_PREP")
        self.assertEqual(len(rows), 1)
        self.assertEqual(tuple(rows[0]), self.loader.TARGET_COLUMNS)
        self.assertEqual(rows[0]["written_work_percentage"], 90.0)
        self.assertEqual(rows[0]["performance_task_percentage"], 88.0)
        self.assertEqual(rows[0]["summative_test_percentage"], 87.2)
        self.assertEqual(rows[0]["initial_grade"], 88.16)
        self.assertEqual(rows[0]["term_grade"], 92)
        self.assertEqual(rows[0]["batch_id"], "BATCH_PREP")
        self.assertNotIn("batch_id", original)

    def test_tc1_preparation_does_not_clean_or_recalculate(self):
        """Loading only projects already-transformed values, without altering them."""
        original = make_transformed_record(student_name="  Juan Dela Cruz  ", initial_grade=70.25)
        prepared = self.loader.prepare_records_for_loading([original], "BATCH_PREP")[0]
        self.assertEqual(prepared["student_name"], "  Juan Dela Cruz  ")
        self.assertEqual(prepared["initial_grade"], 70.25)
        self.assertEqual(original["student_name"], "  Juan Dela Cruz  ")

    def test_tc1_invalid_component_structure_rejected(self):
        """A missing grading-components object is not silently accepted."""
        record = make_transformed_record()
        record.pop("components")
        with self.assertRaises(self.loader.LoadError):
            self.loader.prepare_records_for_loading([record], "BATCH_PREP")

    # CASE 2 — Existing Record Validation (incremental upsert)
    def test_tc2_existing_record_updates_in_place(self):
        """An existing student-subject-term is updated, not duplicated."""
        self.write_manifest()
        first = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual((first["status"], first["records_inserted"]), ("SUCCESS", 1), first)
        updated = self.rows()
        updated[0]["term_grade"] = 78
        self.write_manifest(run_id="TRN_TEST2", batch_id="BATCH_TEST2", rows=updated)
        second = self.loader.run_loading_pipeline("TRN_TEST2", self.database)
        self.assertEqual((second["status"], second["records_inserted"], second["records_updated"]),
                         ("SUCCESS", 0, 1), second)
        self.assertEqual(self.query("SELECT term_grade,batch_id FROM fact_term_grades"), [(78, "BATCH_TEST2")])
        self.assertEqual(self.query("SELECT COUNT(*) FROM fact_term_grades"), [(1,)])

    def test_tc2_same_batch_rerun_skipped(self):
        """The same approved batch cannot inflate the target on rerun."""
        self.write_manifest()
        first = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        second = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(first["status"], "SUCCESS", first)
        self.assertEqual(second["status"], "SKIPPED", second)
        self.assertEqual(second["pipeline_action"], "ALREADY_LOADED_NO_CHANGE")
        self.assertEqual(self.query("SELECT COUNT(*) FROM load_batches"), [(1,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM fact_term_grades"), [(1,)])

    # CASE 3 — New Record Identification / inactive history
    def test_tc3_new_fact_added_without_unrelated_rows(self):
        """A new key is inserted while an existing key is upserted."""
        self.write_manifest()
        self.assertEqual(self.loader.run_loading_pipeline("TRN_TEST1", self.database)["status"], "SUCCESS")
        rows = [make_transformed_record(), make_transformed_record(student_id="stu-002", student_name="Maria Santos")]
        self.write_manifest(run_id="TRN_TEST2", batch_id="BATCH_TEST2", rows=rows)
        result = self.loader.run_loading_pipeline("TRN_TEST2", self.database)
        self.assertEqual((result["status"], result["records_inserted"], result["records_updated"]),
                         ("SUCCESS", 1, 1), result)
        self.assertEqual(self.query("SELECT student_id FROM fact_term_grades WHERE is_current=1 ORDER BY student_id"),
                         [("stu-001",), ("stu-002",)])

    def test_tc3_missing_old_key_marked_inactive(self):
        """An absent key is soft-deactivated, not physically deleted."""
        self.write_manifest()
        self.assertEqual(self.loader.run_loading_pipeline("TRN_TEST1", self.database)["status"], "SUCCESS")
        second_row = make_transformed_record(term=2)
        self.write_manifest(run_id="TRN_TEST2", batch_id="BATCH_TEST2", rows=[second_row])
        self.assertEqual(self.loader.run_loading_pipeline("TRN_TEST2", self.database)["status"], "SUCCESS")
        self.assertEqual(self.query("SELECT term,is_current FROM fact_term_grades ORDER BY term"), [(1, 0), (2, 1)])

    # CASE 4 — Database Connection Error Handling
    def test_tc4_connection_error_stops_before_insertion(self):
        """An unavailable target database fails cleanly with no inserted facts."""
        self.write_manifest()
        with patch.object(self.loader, "connect_to_target_db", side_effect=sqlite3.OperationalError("unable to open database file")):
            result = self.loader.run_loading_pipeline("TRN_TEST1", self.database, retries=0)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertEqual(result["records_inserted"], 0)
        self.assertEqual(result["acceptance_decision"], "REJECTED")
        self.assertFalse(self.database.exists())

    def test_tc4_locked_database_retries_then_succeeds(self):
        """Only SQLite busy/locked errors are retried under the configured limit."""
        self.write_manifest()
        original_connect = self.loader.connect_to_target_db
        attempts = []

        def flaky(path):
            attempts.append(path)
            if len(attempts) == 1:
                raise sqlite3.OperationalError("database is locked")
            return original_connect(path)

        with patch.object(self.loader, "connect_to_target_db", side_effect=flaky):
            result = self.loader.run_loading_pipeline("TRN_TEST1", self.database, retries=1, retry_wait_seconds=0)
        self.assertEqual(result["status"], "SUCCESS", result)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(result["retry_attempts"], 1)

    def test_tc4_target_schema_mismatch_rejected(self):
        """Wrong target-table columns fail the Load contract check."""
        self.write_manifest()
        self.database.parent.mkdir(parents=True)
        with closing(sqlite3.connect(self.database)) as connection, connection:
            connection.execute("CREATE TABLE dim_sections (unexpected INTEGER)")
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertIn("contract", result["error_message"].lower())

    # CASE 5 — Data Integrity Validation
    def test_tc5_duplicate_primary_key_rejected(self):
        """Duplicate student-subject-term records stop the entire batch."""
        self.write_manifest(rows=self.rows() * 2)
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertEqual(result["records_rejected"], 2, result)
        self.assertIn("duplicate", result["error_message"].lower())
        self.assertFalse(self.database.exists())

    def test_tc5_missing_identifier_rejected(self):
        """Null student identifiers fail mandatory pre-load checks."""
        self.write_manifest(rows=[make_transformed_record(student_id=None)])
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertIn("student_id", result["error_message"])
        self.assertEqual(result["records_inserted"], 0)

    def test_tc5_out_of_range_grade_rejected(self):
        """Invalid official grades and grade levels do not reach the warehouse."""
        row = make_transformed_record(grade_level=-2, term_grade=101)
        self.write_manifest(rows=[row])
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertIn("grade_level", result["error_message"])
        self.assertIn("term_grade", result["error_message"])

    def test_tc5_official_grade_below_60_allowed(self):
        """Loading uses the Transformation-defined 0–100 grade domain."""
        self.write_manifest(rows=[make_transformed_record(term_grade=55)])
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "SUCCESS", result)
        self.assertEqual(self.query("SELECT term_grade FROM fact_term_grades"), [(55,)])

    # CASE 6 — Successful Loading Validation / Reconciliation
    def test_tc6_approved_batch_reconciles_and_logs(self):
        """Approved handover passes pre/post checks, audits, and target relationships."""
        rows = [make_transformed_record(term=1), make_transformed_record(term=2)]
        self.write_manifest(rows=rows)
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "SUCCESS", result)
        self.assertEqual(result["records_received"], 2)
        self.assertEqual((result["records_inserted"], result["records_updated"], result["records_rejected"]), (2, 0, 0))
        self.assertEqual(result["validation_results"]["pre_load"]["status"], "PASS")
        self.assertEqual(result["validation_results"]["post_load"]["status"], "PASS")
        self.assertEqual(result["validation_results"]["post_load"]["target_batch_records"], 2)
        self.assertEqual(self.query("SELECT COUNT(*) FROM fact_term_grades WHERE is_current=1"), [(2,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM dim_sections"), [(1,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM dim_students"), [(1,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM dim_subjects"), [(1,)])
        self.assertEqual(self.query("SELECT status,records_received FROM load_batches"), [("SUCCESS", 2)])
        with closing(sqlite3.connect(self.database)) as connection, connection:
            connection.execute("PRAGMA foreign_keys=ON")
            self.assertEqual(connection.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertEqual(self.read_log(self.loader.LOAD_LOG)[-1]["status"], "SUCCESS")
        self.assertEqual(self.read_log(self.loader.NOTIFICATION_LOG)[-1]["recipient_role"],
                         "Dashboard / Reporting Maintainer")

    def test_tc6_handover_count_mismatch_rejected(self):
        """Incorrect approved manifest record counts block loading."""
        path = self.write_manifest()
        manifest = json.loads(path.read_text(encoding="utf-8"))
        manifest["record_counts"]["records_output"] = 3
        path.write_text(json.dumps(manifest), encoding="utf-8")
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertIn("count", result["error_message"].lower())
        self.assertFalse(self.database.exists())

    def test_tc6_unsafe_manifest_output_path_blocked(self):
        """Loading never follows a manifest path outside its approved batch."""
        path = self.write_manifest()
        manifest = json.loads(path.read_text(encoding="utf-8"))
        # Place a valid, readable copy OUTSIDE the approved snapshot folder so
        # the failure proves path protection, not merely missing-file detection.
        original_path = Path(manifest["output_files"][0]["path"])
        other_path = self.root / "data" / "transformed" / original_path.name
        other_path.parent.mkdir(parents=True)
        shutil.copy2(original_path, other_path)
        manifest["output_files"][0]["path"] = str(other_path)
        path.write_text(json.dumps(manifest), encoding="utf-8")
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertIn("unsafe", result["error_message"].lower())
        self.assertFalse(self.database.exists())

    # CASE 7 — Loading Failure Handling / Transaction Rollback
    def test_tc7_postload_failure_rolls_back_every_table(self):
        """A failed post-load check leaves no fact or audit rows committed."""
        self.write_manifest()
        with patch.object(self.loader, "post_load_validation", side_effect=self.loader.LoadError("Injected post-load failure")):
            result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertTrue(result["rolled_back"], result)
        for table in ("fact_term_grades", "dim_sections", "dim_subjects", "dim_students", "load_batches"):
            self.assertEqual(self.query(f"SELECT COUNT(*) FROM {table}"), [(0,)], table)

    def test_tc7_failed_new_batch_preserves_previous_snapshot(self):
        """Rollback of batch 2 does not change successfully loaded batch 1."""
        self.write_manifest()
        self.assertEqual(self.loader.run_loading_pipeline("TRN_TEST1", self.database)["status"], "SUCCESS")
        changed = make_transformed_record(term_grade=78)
        self.write_manifest(run_id="TRN_TEST2", batch_id="BATCH_TEST2", rows=[changed])
        with patch.object(self.loader, "post_load_validation", side_effect=self.loader.LoadError("Injected check failure")):
            result = self.loader.run_loading_pipeline("TRN_TEST2", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertTrue(result["rolled_back"])
        self.assertEqual(self.query("SELECT term_grade,batch_id,is_current FROM fact_term_grades"), [(92, "BATCH_TEST1", 1)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM load_batches"), [(1,)])

    def test_tc7_manual_override_cannot_bypass_critical_validation(self):
        """A reviewer cannot approve an invalid grade-level record."""
        row = make_transformed_record(grade_level=0, term_grade=None, term_grade_status="AWAITING_TRANSMUTATION")
        self.write_manifest(rows=[row])
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database,
                                                  approve_warnings=True, reviewer="ETL Developer", remarks="Reviewed")
        self.assertEqual(result["status"], "FAILED", result)
        self.assertFalse(self.database.exists())

    # CASE 8 — Successful Loading / Manual Review / Published Snapshot
    def test_tc8_manual_review_hold_then_documented_approval(self):
        """Non-critical grade warning holds until reviewer and remarks are supplied."""
        row = make_transformed_record(term_grade=None, term_grade_status="AWAITING_TRANSMUTATION")
        self.write_manifest(rows=[row])
        held = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(held["status"], "MANUAL_REVIEW", held)
        self.assertEqual(held["pipeline_action"], "HOLD_BATCH")
        self.assertFalse(self.database.exists())
        approved = self.loader.run_loading_pipeline("TRN_TEST1", self.database,
                                                    approve_warnings=True, reviewer="ETL Developer",
                                                    remarks="Pending official grade reviewed")
        self.assertEqual(approved["status"], "SUCCESS", approved)
        self.assertEqual(self.query("SELECT term_grade FROM fact_term_grades"), [(None,)])
        self.assertEqual(self.query("SELECT reviewer FROM load_batches"), [("ETL Developer",)])

    def test_tc8_review_override_needs_reviewer_and_remarks(self):
        """A warning override without documented approval must fail."""
        row = make_transformed_record(term_grade=None, term_grade_status="AWAITING_TRANSMUTATION")
        self.write_manifest(rows=[row])
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database, approve_warnings=True)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertIn("reviewer", result["error_message"])
        self.assertFalse(self.database.exists())

    def test_tc8_unapproved_transformation_handover_blocked(self):
        """A Transformation batch awaiting acceptance cannot be loaded."""
        self.write_manifest(decision="MANUAL_REVIEW")
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED", result)
        self.assertEqual(result["records_inserted"], 0)
        self.assertFalse(self.database.exists())

    def test_tc8_approved_snapshot_used_not_mutable_transformed_file(self):
        """An unrelated changed transformed output does not affect the approved snapshot."""
        self.write_manifest()
        mutable = self.root / "data" / "transformed" / "term_grade_results.json"
        mutable.parent.mkdir(parents=True)
        mutable.write_text("invalid JSON", encoding="utf-8")
        result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "SUCCESS", result)
        self.assertEqual(self.query("SELECT COUNT(*) FROM fact_term_grades"), [(1,)])

    def test_tc8_find_latest_and_by_batch_id_handover(self):
        """Auto-discover latest APPROVED handover and resolve by batch_id with mismatch check."""
        self.write_manifest(run_id="TRN_TEST1", batch_id="BATCH_TEST1")
        manifest1 = self.root / "data" / "handover" / "approved" / "TRN_TEST1.json"
        m1 = json.loads(manifest1.read_text(encoding="utf-8"))
        m1["decision_timestamp"] = "2026-12-06T10:00:00+00:00"
        manifest1.write_text(json.dumps(m1, indent=2), encoding="utf-8")

        self.write_manifest(run_id="TRN_TEST2", batch_id="BATCH_TEST2")
        manifest2 = self.root / "data" / "handover" / "approved" / "TRN_TEST2.json"
        m2 = json.loads(manifest2.read_text(encoding="utf-8"))
        m2["decision_timestamp"] = "2026-12-06T12:00:00+00:00"
        manifest2.write_text(json.dumps(m2, indent=2), encoding="utf-8")

        self.assertEqual(self.loader.find_latest_approved_run_id(), "TRN_TEST2")
        self.assertEqual(self.loader.find_approved_run_id_by_batch_id("BATCH_TEST1"), "TRN_TEST1")
        with self.assertRaises(self.loader.LoadError):
            self.loader.find_approved_run_id_by_batch_id("BATCH_DOES_NOT_EXIST")

        mismatch = self.loader.run_loading_pipeline("TRN_TEST1", self.database, expected_batch_id="BATCH_TEST2")
        self.assertEqual(mismatch["status"], "FAILED")
        self.assertIn("batch_id mismatch", mismatch["error_message"])

    def test_tc8_portable_relative_handover_paths(self):
        """Portable project-relative handover paths resolve safely and load."""
        self.write_manifest(run_id="TRN_TEST1", batch_id="BATCH_TEST1")
        manifest_path = self.root / "data" / "handover" / "approved" / "TRN_TEST1.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for entry in manifest["output_files"]:
            entry["path"] = f"data/handover/approved/TRN_TEST1/outputs/{entry['filename']}"
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        import transformation_acceptance as ta
        with unittest.mock.patch.object(self.loader, "PROJECT_ROOT", self.root), \
             unittest.mock.patch.object(ta, "PIPELINE_DIR", self.root):
            result = self.loader.run_loading_pipeline("TRN_TEST1", self.database, expected_batch_id="BATCH_TEST1")
        self.assertEqual(result["status"], "SUCCESS", result)
        self.assertEqual(result["batch_id"], "BATCH_TEST1")
        self.assertEqual(result["excluded_records_count"], 0)
        self.assertEqual(self.query("SELECT COUNT(*) FROM fact_term_grades"), [(1,)])

    def test_tc8_unsafe_relative_traversal_blocked(self):
        """Relative path traversal outside approved/<run_id>/outputs/ is blocked."""
        self.write_manifest(run_id="TRN_TEST1", batch_id="BATCH_TEST1")
        outside = self.root / "data" / "transformed" / "excluded_records.json"
        outside.parent.mkdir(parents=True, exist_ok=True)
        outside.write_text("[]", encoding="utf-8")

        manifest_path = self.root / "data" / "handover" / "approved" / "TRN_TEST1.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for entry in manifest["output_files"]:
            if entry["filename"] == "excluded_records.json":
                entry["path"] = "data/transformed/excluded_records.json"
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        import transformation_acceptance as ta
        with unittest.mock.patch.object(self.loader, "PROJECT_ROOT", self.root), \
             unittest.mock.patch.object(ta, "PIPELINE_DIR", self.root):
            result = self.loader.run_loading_pipeline("TRN_TEST1", self.database)
        self.assertEqual(result["status"], "FAILED")
        self.assertIn("Unsafe or unexpected approved handover path", result["error_message"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
