# Author: <ENTER ACTUAL STUDENT AUTHOR BEFORE SUBMISSION>
# Date: 2026-12-16
# Test Suite: Extraction, Transformation, Loading
# Description: Run all 19 required SQA cases once using mocked, isolated unit tests.

from __future__ import annotations

import sys
import unittest
import json
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import os
os.environ["EDULITE_DISABLE_PREFECT"] = "1"

from test_extraction_unit_suite import TestExtractionUnitSuite
from test_transformation_unit_suite import TestTransformationUnitSuite
from test_loading_unit_suite import TestLoadingUnitSuite


SUITES = (
    ("EXTRACTION", TestExtractionUnitSuite, 5),
    ("TRANSFORMATION", TestTransformationUnitSuite, 6),
    ("LOADING", TestLoadingUnitSuite, 8),
)


def main() -> int:
    total_run = total_failed = total_errors = total_skipped = 0
    reports = []
    runner = unittest.TextTestRunner(stream=sys.stdout, verbosity=2)

    for name, test_class, expected_count in SUITES:
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(test_class)
        if suite.countTestCases() != expected_count:
            print(f"ERROR: {name}: expected {expected_count} test cases, found {suite.countTestCases()}")
            return 1
        print("\n" + "=" * 72)
        print(f"{name} SQA SUITE — {expected_count} REQUIRED CASES")
        print("=" * 72)
        result = runner.run(suite)
        total_run += result.testsRun
        total_failed += len(result.failures)
        total_errors += len(result.errors)
        total_skipped += len(result.skipped)
        reports.append({
            "suite": name,
            "cases_expected": expected_count,
            "cases_executed": result.testsRun,
            "failures": len(result.failures),
            "errors": len(result.errors),
            "skipped": len(result.skipped),
            "passed": result.testsRun - len(result.failures) - len(result.errors) - len(result.skipped),
            "failure_details": [{"test": str(test), "traceback": trace[-3500:]} for test, trace in result.failures],
            "error_details": [{"test": str(test), "traceback": trace[-3500:]} for test, trace in result.errors],
        })

    print("\n" + "=" * 72)
    print("FINAL SQA SUMMARY")
    print(f"Required cases: 19 | Executed: {total_run} | Failures: {total_failed} | "
          f"Errors: {total_errors} | Skipped: {total_skipped}")
    status = (total_run == 19 and total_failed == 0 and total_errors == 0 and total_skipped == 0)
    print("STATUS: " + ("PASSED" if status else "FAILED"))
    print("Unit tests use mocked external services and connections; no real SQLite database is written.")
    # This JSON file is evidence for SQA review and contains no student grade data.
    report_path = PROJECT_ROOT / "tests" / "sqa_test_results.json"
    report_path.write_text(json.dumps({
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "PASSED" if status else "FAILED",
        "total_cases": total_run,
        "failures": total_failed,
        "errors": total_errors,
        "skipped": total_skipped,
        "suites": reports,
    }, indent=2), encoding="utf-8")
    print(f"SQA evidence report: {report_path}")
    return 0 if status else 1


if __name__ == "__main__":
    sys.exit(main())
