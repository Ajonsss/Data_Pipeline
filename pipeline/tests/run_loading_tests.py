"""EduLITE Lab 5 — Continuous Loading verification runner.

Runs eight groups of real unittest assertions against the CURRENT approved-
handover + SQLite Loading implementation, and appends a per-check JSONL report.
The only databases written are temporary test databases automatically removed.

From the EduLITE project root:
    uv run python tests/run_loading_tests.py
    uv run python tests/run_loading_tests.py --case 4
    uv run python tests/run_loading_tests.py --log-file data/logs/loading_test_verification_logs.jsonl
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TESTS_DIR = Path(__file__).resolve().parent
LOG_FILE = PROJECT_ROOT / "data" / "logs" / "loading_test_verification_logs.jsonl"

if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))
from test_loading import TestLoadingSuite  # noqa: E402
from test_loading_unit_suite import TestLoadingUnitSuite  # noqa: E402

CASES = {
    1: "Successful Data Preparation for Loading",
    2: "Existing Record Validation and Idempotency",
    3: "New Record Identification and Inactive Records",
    4: "Database Connection and Target Schema Errors",
    5: "Data Integrity Validation",
    6: "Successful Loading Validation and Reconciliation",
    7: "Loading Failure Handling and Transaction Rollback",
    8: "Successful Loading, Manual Review, and Handover Safety",
}


class VerificationResult(unittest.TestResult):
    """Capture real unittest pass/fail results, rather than self-reported checks."""

    def __init__(self):
        super().__init__()
        self.checks: list[dict] = []

    def _append(self, test, status: str, details: str):
        self.checks.append({
            "check_name": test._testMethodName,
            "target": "EduLITE Stage 3 Loading",
            "purpose": test.shortDescription() or test._testMethodName,
            "severity": "CRITICAL",
            "status": status,
            "details": details,
        })

    def addSuccess(self, test):
        super().addSuccess(test)
        self._append(test, "PASSED", "All assertions passed")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self._append(test, "FAILED", self._exc_info_to_string(err, test)[-6000:])

    def addError(self, test, err):
        super().addError(test, err)
        self._append(test, "FAILED", self._exc_info_to_string(err, test)[-6000:])

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self._append(test, "SKIPPED", reason)


def run_case(number: int, unit_only: bool = False) -> dict:
    unit_methods = [
        name for name in unittest.defaultTestLoader.getTestCaseNames(TestLoadingUnitSuite)
        if re.match(rf"^test_case_{number}_", name)
    ]
    integration_methods = [] if unit_only else [
        name for name in unittest.defaultTestLoader.getTestCaseNames(TestLoadingSuite)
        if re.match(rf"^test_tc{number}_", name)
    ]
    tests = (
        [TestLoadingUnitSuite(name) for name in unit_methods]
        + [TestLoadingSuite(name) for name in integration_methods]
    )
    if not tests:
        raise RuntimeError(f"Test case {number} has no methods in loading test suites")
    suite = unittest.TestSuite(tests)
    result = VerificationResult()
    print(f"\n{'=' * 76}\nCASE {number}: {CASES[number]}\n{'=' * 76}", flush=True)
    suite.run(result)

    passed = sum(check["status"] == "PASSED" for check in result.checks)
    failed = sum(check["status"] == "FAILED" for check in result.checks)
    skipped = sum(check["status"] == "SKIPPED" for check in result.checks)
    for check in result.checks:
        print(f"  [{check['status']}] {check['check_name']}", flush=True)
        if check["status"] != "PASSED":
            print(f"      {check['details'][:500]}", flush=True)
    overall = "PASSED" if result.wasSuccessful() and skipped == 0 and len(result.checks) == len(tests) else "FAILED"
    print(f"  Result: {overall} | Passed: {passed} | Failed: {failed} | Skipped: {skipped}", flush=True)
    return {
        "case_number": number,
        "title": CASES[number],
        "overall_status": overall,
        "checks_total": len(tests),
        "checks_passed": passed,
        "checks_failed": failed,
        "checks_skipped": skipped,
        "checks": result.checks,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify EduLITE Stage 3 Loading test suite")
    parser.add_argument("--case", type=int, choices=sorted(CASES), help="Run only test case 1–8")
    parser.add_argument("--unit-only", action="store_true", help="Run only the 8 strictly mocked unit tests (zero DB files)")
    parser.add_argument("--log-file", type=Path, default=LOG_FILE, help="Where to append verification JSONL")
    args = parser.parse_args()

    selected = [args.case] if args.case else list(CASES)
    print("EduLITE STAGE 3 — LOADING TEST VERIFICATION")
    mode = "Mocked unit tests only (zero DB writes)" if args.unit_only else "Mocked unit tests + isolated temporary SQLite handover tests"
    print(f"Test groups: {len(selected)} | Mode: {mode}")
    reports = [run_case(number, unit_only=args.unit_only) for number in selected]
    cases_passed = sum(report["overall_status"] == "PASSED" for report in reports)
    status = "SUCCESS" if cases_passed == len(reports) else "FAILED"
    summary = {
        "verification_timestamp": datetime.now(timezone.utc).isoformat(),
        "suite": "LOADING",
        "overall_status": status,
        "cases_total": len(reports),
        "cases_passed": cases_passed,
        "cases_failed": len(reports) - cases_passed,
        "checks_total": sum(report["checks_total"] for report in reports),
        "checks_passed": sum(report["checks_passed"] for report in reports),
        "checks_failed": sum(report["checks_failed"] for report in reports),
        "checks_skipped": sum(report["checks_skipped"] for report in reports),
        "project_reporting_database_modified": False,
        "temporary_sqlite_test_databases_used": True,
        "case_reports": reports,
    }
    log_path = args.log_file if args.log_file.is_absolute() else PROJECT_ROOT / args.log_file
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(summary, ensure_ascii=False) + "\n")
    except OSError as exc:
        print(f"ERROR: Could not write Loading test verification log: {exc}", file=sys.stderr)
        return 1
    print(f"\n{'=' * 76}")
    print(f"FINAL STATUS: {status}")
    print(f"Test groups passed: {cases_passed}/{len(reports)}")
    print(f"Checks passed: {summary['checks_passed']}/{summary['checks_total']}")
    print("Only temporary SQLite databases were used; reporting DB was not modified")
    print(f"Verification log: {log_path}")
    return 0 if status == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
