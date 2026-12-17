"""Unified IT 414 SQA Unit Test Runner (Extraction 5/5 + Transformation 6/6 + Loading 8/8 = 19/19).

Runs all 19 rubric-aligned unit tests cleanly with zero writes to MongoDB,
production logs, or the SQLite reporting warehouse.

Run from pipeline/:
    uv run --no-sync python tests/run_all_sqa_tests.py
"""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

os.environ["EDULITE_DISABLE_PREFECT"] = "1"

TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

from test_extraction_unit_suite import TestExtractionUnitSuite  # noqa: E402
from test_loading_unit_suite import TestLoadingUnitSuite  # noqa: E402
from test_transformation_unit_suite import TestTransformationUnitSuite  # noqa: E402

SECTIONS = [
    ("Extraction Unit Test (5 Rubric Items)", TestExtractionUnitSuite),
    ("Transformation Unit Test (6 Rubric Items)", TestTransformationUnitSuite),
    ("Loading Unit Test (8 Rubric Items)", TestLoadingUnitSuite),
]


def main() -> int:
    print("=" * 76)
    print("IT 414 - SYSTEM QUALITY ASSURANCE: FULL ETL UNIT TEST VERIFICATION (19/19)")
    print("=" * 76)

    loader = unittest.defaultTestLoader
    total_tests = 0
    total_passed = 0
    total_failed = 0

    for title, test_cls in SECTIONS:
        print(f"\n{title}")
        print("-" * 76)
        suite = loader.loadTestsFromTestCase(test_cls)
        test_names = [test._testMethodName for test in suite]
        result = unittest.TestResult()
        suite.run(result)

        failed_names = {test._testMethodName for test, _ in result.failures + result.errors}
        for name in test_names:
            total_tests += 1
            if name in failed_names:
                total_failed += 1
                print(f"  [FAILED] {name}")
            else:
                total_passed += 1
                print(f"  [PASSED] {name}")

        for test, tb in result.failures + result.errors:
            print(f"\n--- Failure details: {test._testMethodName} ---\n{tb}")

    print("\n" + "=" * 76)
    status = "SUCCESS" if total_failed == 0 else "FAILED"
    print(f"FINAL SQA STATUS: {status} | Passed: {total_passed}/{total_tests} | Failed: {total_failed}")
    print("Isolation: Mocked in-memory unit tests only (no production DB or logs modified).")
    print("=" * 76)
    return 0 if total_failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
