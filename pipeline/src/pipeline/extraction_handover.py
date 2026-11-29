"""Read the latest approved Extraction snapshot, never mutable data/raw files.

Used by Transformation Input, Data Profiling and Data Cleaning.
The snapshot is validated against the Extraction log and its SHA-256 manifest.
A newer FAILED Extraction blocks the pipeline (no stale-success fallback).
"""

import hashlib
import json
from pathlib import Path

from bson import json_util

PIPELINE_DIR = Path(__file__).resolve().parents[2]
EXTRACTION_LOG = PIPELINE_DIR / "data" / "logs" / "extraction_logs.jsonl"
HANDOVER_ROOT = PIPELINE_DIR / "data" / "handover" / "extraction"
COLLECTIONS = (
    "students", "sections", "subjects", "assessments", "assessmentScores"
)


class HandoverError(RuntimeError):
    """The latest Extraction batch is not eligible for Transformation."""


def _read_extraction_logs():
    if not EXTRACTION_LOG.is_file():
        raise HandoverError(
            f"No Extraction log found: {EXTRACTION_LOG}. "
            "Run extraction.py --local first."
        )

    entries = []
    with EXTRACTION_LOG.open("r", encoding="utf-8") as handle:
        for number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError as exc:
                raise HandoverError(
                    f"Invalid Extraction log JSON on line {number}: {exc}"
                ) from exc
            if not isinstance(entry, dict):
                raise HandoverError(
                    f"Invalid Extraction log entry on line {number}."
                )
            entries.append(entry)
    return entries


def _latest_summary(logs):
    # Include PIPELINE_ERROR so an unexpected failure cannot silently fall
    # back to an earlier successful Extraction run.
    attempts = [
        entry for entry in logs
        if entry.get("table_or_file_name") in ("PIPELINE_SUMMARY", "PIPELINE_ERROR")
    ]
    if not attempts:
        raise HandoverError(
            "No completed Extraction attempt found. Run extraction.py --local first."
        )

    latest = attempts[-1]
    run_id = latest.get("pipeline_run_id")
    if (
        latest.get("table_or_file_name") != "PIPELINE_SUMMARY"
        or latest.get("extraction_status") != "SUCCESS"
    ):
        raise HandoverError(
            f"Latest Extraction run {run_id or '(unknown)'} is FAILED. "
            "Handover is blocked. Do not use an older successful batch."
        )
    if not isinstance(run_id, str) or not run_id or Path(run_id).name != run_id:
        raise HandoverError("Latest successful Extraction log has an invalid run ID.")
    return latest


def load_verified_handover():
    """Return (run_id, collection records, record counts, handover directory).

    Checks log status, location, manifest, filenames, record counts and hashes.
    No files are read from data/raw/ by this function.
    """
    logs = _read_extraction_logs()
    summary = _latest_summary(logs)
    run_id = summary["pipeline_run_id"]

    recorded_dir = summary.get("handover_directory")
    if not recorded_dir:
        raise HandoverError(
            f"Extraction run {run_id} has no handover directory. "
            "Rerun your handover-enabled extraction.py --local."
        )

    root = HANDOVER_ROOT.resolve()
    folder = Path(recorded_dir).resolve()
    if folder.parent != root or folder.name != run_id:
        raise HandoverError(
            f"Invalid Extraction handover path for run {run_id}: {folder}"
        )
    if not folder.is_dir():
        raise HandoverError(f"Extraction handover folder is missing: {folder}")

    manifest_path = folder / "handover_manifest.json"
    if not manifest_path.is_file():
        raise HandoverError(f"Handover manifest is missing: {manifest_path}")

    recorded_manifest = summary.get("handover_manifest")
    if recorded_manifest and Path(recorded_manifest).resolve() != manifest_path.resolve():
        raise HandoverError("Handover manifest path does not match Extraction log.")

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HandoverError(f"Handover manifest is not readable: {exc}") from exc

    if not isinstance(manifest, dict):
        raise HandoverError("Handover manifest must be a JSON object.")
    if manifest.get("pipeline_run_id") != run_id:
        raise HandoverError("Handover manifest run ID does not match Extraction run.")
    if manifest.get("handover_status") not in ("VALIDATED", "ACCEPTED_WITH_WARNINGS"):
        raise HandoverError("Handover manifest is not validated/accepted.")

    file_metadata = manifest.get("files")
    if not isinstance(file_metadata, dict) or set(file_metadata) != set(COLLECTIONS):
        raise HandoverError("Handover manifest does not list exactly five collections.")

    per_collection_log = {
        entry.get("table_or_file_name"): entry
        for entry in logs
        if entry.get("pipeline_run_id") == run_id
        and entry.get("table_or_file_name") in COLLECTIONS
    }
    if set(per_collection_log) != set(COLLECTIONS):
        raise HandoverError("Extraction logs are missing one or more collections.")

    batch = {}
    record_counts = {}
    for collection in COLLECTIONS:
        entry = per_collection_log[collection]
        if entry.get("extraction_status") != "SUCCESS":
            raise HandoverError(f"Extraction log for {collection} is not SUCCESS.")

        info = file_metadata[collection]
        if not isinstance(info, dict) or info.get("filename") != f"{collection}.json":
            raise HandoverError(f"Invalid filename in manifest for {collection}.")
        expected_count = entry.get("records_extracted")
        if not isinstance(expected_count, int) or expected_count < 0:
            raise HandoverError(f"Invalid record count in Extraction log for {collection}.")
        if info.get("records") != expected_count:
            raise HandoverError(f"Manifest/Extraction count mismatch for {collection}.")
        expected_hash = info.get("sha256")
        if not isinstance(expected_hash, str) or len(expected_hash) != 64:
            raise HandoverError(f"Missing SHA-256 checksum for {collection}.")
        log_hash = entry.get("validation_results", {}).get("source_sha256")
        if log_hash and log_hash != expected_hash:
            raise HandoverError(f"Manifest/Extraction checksum mismatch for {collection}.")

        source = folder / f"{collection}.json"
        try:
            source_bytes = source.read_bytes()
        except OSError as exc:
            raise HandoverError(f"Handover file missing or unreadable: {source}") from exc
        if hashlib.sha256(source_bytes).hexdigest() != expected_hash:
            raise HandoverError(f"Handover file changed after validation: {source}")
        try:
            records = json_util.loads(source_bytes.decode("utf-8"))
        except (ValueError, UnicodeError) as exc:
            raise HandoverError(f"Invalid JSON in handover {collection}: {exc}") from exc
        if not isinstance(records, list) or len(records) != expected_count:
            raise HandoverError(
                f"Record count mismatch in {collection}: "
                f"expected {expected_count}, found "
                f"{len(records) if isinstance(records, list) else 'non-array JSON'}."
            )
        batch[collection] = records
        record_counts[collection] = len(records)

    if manifest.get("total_records") != sum(record_counts.values()):
        raise HandoverError("Handover manifest total record count is incorrect.")
    if summary.get("records_extracted") != sum(record_counts.values()):
        raise HandoverError("Extraction summary total record count is incorrect.")

    return run_id, batch, record_counts, folder
