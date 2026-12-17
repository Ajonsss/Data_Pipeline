import argparse
import hashlib
import json
import math
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

from bson import ObjectId, json_util
from bson.errors import BSONError

def _fallback_decorator(*d_args, **d_kwargs):
    def wrap(func):
        func.fn = func
        return func
    if len(d_args) == 1 and callable(d_args[0]) and not d_kwargs:
        return wrap(d_args[0])
    return wrap


if os.getenv("EDULITE_DISABLE_PREFECT", "").lower() in ("1", "true", "yes"):
    flow = _fallback_decorator
    Failed = None
else:
    try:
        from prefect import flow
        from prefect.states import Failed
    except ImportError:
        flow = _fallback_decorator
        Failed = None

PIPELINE_DIR = Path(__file__).resolve().parents[2]
OUTPUT_DIR = PIPELINE_DIR / "data" / "raw"
LOG_FILE = PIPELINE_DIR / "data" / "logs" / "extraction_logs.jsonl"
HANDOVER_DIR = PIPELINE_DIR / "data" / "handover" / "extraction"
QUARANTINE_DIR = PIPELINE_DIR / "data" / "quarantine" / "extraction"

# Preserve the field rules from your original extraction.py.
REQUIRED_FIELDS = {
    "students": ["_id", "name", "grade", "sectionId"],
    "sections": ["_id", "name"],
    "subjects": ["_id", "name"],
    "assessments": ["_id", "name", "subjectId", "totalItems"],
    "assessmentScores": ["_id", "studentId", "assessmentId", "score"],
}

REQUIRED_IDENTIFIERS = {
    "students": ["_id", "sectionId"],
    "sections": ["_id"],
    "subjects": ["_id"],
    "assessments": ["_id", "subjectId"],
    "assessmentScores": ["_id", "studentId", "assessmentId"],
}

COLLECTIONS = list(REQUIRED_FIELDS)


DATE_LIKE_ID_PATTERN = re.compile(
    r"^(?:\d{4}[-/]\d{1,2}[-/]\d{1,2}(?:[T\s]\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?"
    r"|\d{1,2}[-/]\d{1,2}[-/]\d{2,4})$"
)


def missing_value(value):
    """Treat missing, null, and blank strings as missing required values."""
    return value is None or (isinstance(value, str) and not value.strip())


def is_valid_identifier(value):
    """Reject inconsistent identifier values such as dates, booleans, lists, or dicts."""
    if missing_value(value):
        return False
    if isinstance(value, (bool, datetime, date, list, set, tuple)):
        return False
    if isinstance(value, ObjectId):
        return True
    if isinstance(value, dict):
        # Allow Extended JSON ObjectId dicts like {"$oid": "..."} only.
        return set(value.keys()) == {"$oid"} and isinstance(value.get("$oid"), str) and bool(value["$oid"].strip())
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return False
    if isinstance(value, str):
        text = value.strip()
        if DATE_LIKE_ID_PATTERN.match(text):
            return False
        return True
    return False


def format_field_counts(field_counts):
    """Human-readable counts without showing sensitive record contents."""
    return ", ".join(f"{field}={count}" for field, count in sorted(field_counts.items())) or "none"

# Zero invalid records are allowed in these four collections.
STRICT_COLLECTIONS = ("students", "sections", "subjects", "assessments")

# Only assessmentScores is allowed up to 3 invalid records per 1,000 (0.3%).
# Integer comparison avoids floating-point rounding at the boundary.
TOLERANT_COLLECTION = "assessmentScores"
MAX_SCORE_REJECTION_PER_1000 = 3
MAX_SCORE_REJECTION_RATE_PERCENT = 0.3
COLLECTION_THRESHOLDS_PERCENT = {
    **{name: 0.0 for name in STRICT_COLLECTIONS},
    TOLERANT_COLLECTION: MAX_SCORE_REJECTION_RATE_PERCENT,
}


def rejection_rate_percent(rejected, total):
    """Displayed percentage only. Threshold decisions use exact integers."""
    return round(rejected / total * 100, 6) if total else 0.0


def collection_passes_threshold(name, rejected, total):
    """True iff this file meets its own allowed invalid-record rate."""
    if name == TOLERANT_COLLECTION:
        return (
            rejected * 1000 <= total * MAX_SCORE_REJECTION_PER_1000
            if total else rejected == 0
        )
    return rejected == 0


def timestamp():
    """Current UTC time in ISO 8601 format."""
    return datetime.now(timezone.utc).isoformat()


def write_log(metadata):
    """Append metadata; omit source_type from Extraction JSONL logs."""
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    log_entry = {key: value for key, value in metadata.items() if key != "source_type"}
    with LOG_FILE.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(log_entry, ensure_ascii=False) + "\n")


def validate_records(collection_name, records):
    """Check required fields, identifiers, identifier consistency, duplicate IDs, and record structure."""
    missing_field_count = 0
    missing_identifier_count = 0
    invalid_identifier_count = 0
    duplicate_id_count = 0
    invalid_structure_count = 0
    invalid_record_count = 0
    missing_required_records = 0
    missing_fields_by_name = Counter()
    missing_identifiers_by_name = Counter()
    invalid_identifiers_by_name = Counter()
    seen_ids = set()

    for record in records:
        if not isinstance(record, dict):
            invalid_record_count += 1
            invalid_structure_count += 1
            continue

        invalid = False
        has_missing_required = False
        for field in REQUIRED_FIELDS[collection_name]:
            if field not in record or missing_value(record.get(field)):
                missing_field_count += 1
                missing_fields_by_name[field] += 1
                has_missing_required = True
                invalid = True

        for field in REQUIRED_IDENTIFIERS[collection_name]:
            if field not in record or missing_value(record.get(field)):
                missing_identifier_count += 1
                missing_identifiers_by_name[field] += 1
                invalid = True
            elif not is_valid_identifier(record.get(field)):
                invalid_identifier_count += 1
                invalid_identifiers_by_name[field] += 1
                invalid = True

        if has_missing_required:
            missing_required_records += 1

        record_id = record.get("_id")
        if not missing_value(record_id):
            try:
                normalized_id = json_util.dumps(record_id)
            except TypeError:
                normalized_id = repr(record_id)
            if normalized_id in seen_ids:
                duplicate_id_count += 1
                invalid = True
            else:
                seen_ids.add(normalized_id)

        if invalid:
            invalid_record_count += 1

    return {
        "required_fields_present": missing_field_count == 0,
        "required_identifiers_present": missing_identifier_count == 0,
        "identifiers_consistent": invalid_identifier_count == 0,
        "primary_key_unique": duplicate_id_count == 0,
        "record_structure_valid": invalid_structure_count == 0,
        "missing_field_count": missing_field_count,
        "missing_identifier_count": missing_identifier_count,
        "invalid_identifier_count": invalid_identifier_count,
        "duplicate_id_count": duplicate_id_count,
        "invalid_structure_count": invalid_structure_count,
        "invalid_record_count": invalid_record_count,
        "missing_required_records_count": missing_required_records,
        "missing_required_fields_by_name": dict(sorted(missing_fields_by_name.items())),
        "missing_identifier_fields_by_name": dict(sorted(missing_identifiers_by_name.items())),
        "invalid_identifier_fields_by_name": dict(sorted(invalid_identifiers_by_name.items())),
    }


def evaluate_extraction_records(collection_name, records, require_records=True):
    """Validate an in-memory collection without mutating original record values.

    Returns a structured dict suitable for both pipeline checks and unit tests.
    """
    if collection_name not in REQUIRED_FIELDS:
        return {
            "collection": collection_name,
            "status": "FAILED",
            "records": [],
            "records_read": 0,
            "records_rejected": 0,
            "empty_source": False,
            "validation_results": {},
            "error_type": "VALIDATION_ERROR",
            "error_message": f"Unknown collection: {collection_name}",
        }

    if not isinstance(records, list):
        return {
            "collection": collection_name,
            "status": "FAILED",
            "records": [],
            "records_read": 0,
            "records_rejected": 0,
            "empty_source": False,
            "validation_results": {"record_structure_valid": False},
            "error_type": "VALIDATION_ERROR",
            "error_message": f"{collection_name} source must be a list of records.",
        }

    total = len(records)
    if require_records and total == 0:
        return {
            "collection": collection_name,
            "status": "FAILED",
            "records": [],
            "records_read": 0,
            "records_rejected": 0,
            "empty_source": True,
            "validation_results": {"empty_source": True},
            "error_type": "EMPTY_SOURCE",
            "error_message": f"Empty source: {collection_name} contains 0 records, but records are required.",
        }

    validation = validate_records(collection_name, records)
    bad = validation["invalid_record_count"]
    passed = collection_passes_threshold(collection_name, bad, total)
    rate = rejection_rate_percent(bad, total)
    threshold = COLLECTION_THRESHOLDS_PERCENT[collection_name]
    validation["empty_source"] = total == 0
    validation["rejection_rate_percent"] = rate
    validation["rejection_threshold_percent"] = threshold
    validation["rejection_rate_within_threshold"] = passed

    if passed:
        return {
            "collection": collection_name,
            "status": "SUCCESS",
            "records": records,
            "records_read": total,
            "records_rejected": bad,
            "empty_source": total == 0,
            "validation_results": validation,
            "error_type": None,
            "error_message": None,
        }

    if validation["invalid_identifier_count"] > 0:
        error_type = "VALIDATION_ERROR"
        error_message = (
            f"Validation error: {collection_name} contains inconsistent identifier values "
            f"({format_field_counts(validation['invalid_identifier_fields_by_name'])})."
        )
    elif validation["missing_field_count"] > 0 or validation["missing_identifier_count"] > 0:
        error_type = "COMPLETENESS_ERROR"
        error_message = (
            f"Completeness error: {collection_name} has {bad} invalid record(s) ({rate}%), "
            f"exceeding its {threshold}% missing-value/rejection threshold."
        )
    else:
        error_type = "VALIDATION_ERROR"
        error_message = (
            f"Validation error: {collection_name} has {bad} invalid record(s) ({rate}%), "
            f"exceeding its {threshold}% rejection threshold."
        )

    return {
        "collection": collection_name,
        "status": "FAILED",
        "records": [],
        "records_read": total,
        "records_rejected": bad,
        "empty_source": False,
        "validation_results": validation,
        "error_type": error_type,
        "error_message": error_message,
    }


def extract_collection(collection_name, run_id):
    """Read and validate a raw JSON file, returning metadata without logging yet.

    Each file gets its own rejection rule; statuses are finalized after all
    five files have been read. The raw files are never modified.
    """
    started = time.monotonic()
    input_file = OUTPUT_DIR / f"{collection_name}.json"
    metadata = {
        "pipeline_run_id": run_id,
        "table_or_file_name": collection_name,
        "output_file": str(input_file),
        "source_type": "LOCAL_JSON",
        "extraction_start_timestamp": timestamp(),
        "extraction_end_timestamp": None,
        "extraction_status": "FAILED",
        "records_read": 0,
        "records_extracted": 0,
        "records_rejected": 0,
        "extraction_window": "FULL",
        "validation_results": {},
        "error_message": None,
        "extraction_duration_seconds": None,
    }

    try:
        if not input_file.is_file():
            raise FileNotFoundError(f"Required raw JSON file is missing: {input_file}")

        raw_bytes = input_file.read_bytes()
        records = json_util.loads(raw_bytes.decode("utf-8"))
        if not isinstance(records, list):
            raise ValueError(f"{collection_name}.json must contain a JSON array.")
        if len(records) == 0:
            metadata["validation_results"]["empty_source"] = True
            raise ValueError(
                f"Empty source: {collection_name}.json contains 0 records, but records are required."
            )

        metadata["records_read"] = len(records)
        # Raw JSON files remain untouched. This reflects their source count.
        metadata["records_extracted"] = len(records)
        validation = validate_records(collection_name, records)
        metadata["validation_results"] = {
            **validation,
            "empty_source": False,
            "record_counts_match": True,
            "output_file_exists": True,
            "extraction_completed": True,
            "source_sha256": hashlib.sha256(raw_bytes).hexdigest(),
        }
        metadata["records_rejected"] = validation["invalid_record_count"]

    except (OSError, ValueError, UnicodeError, BSONError) as error:
        # A missing/unreadable file, malformed JSON, or non-array top-level
        # structure is a hard failure regardless of the rejection percentage.
        metadata["error_message"] = str(error)
        metadata["validation_results"]["extraction_completed"] = False

    finally:
        metadata["extraction_end_timestamp"] = timestamp()
        metadata["extraction_duration_seconds"] = round(
            time.monotonic() - started, 3
        )

    return metadata



def create_validated_handover(run_id, collection_logs, total_flagged, rejection_rate_percent):
    """Snapshot all five validated raw files into an isolated handover batch.

    The directory is published only after every copy has passed its checksum
    and record-count verification. Failed/incomplete copies are deleted.
    """
    HANDOVER_DIR.mkdir(parents=True, exist_ok=True)
    final_dir = HANDOVER_DIR / run_id
    if final_dir.exists():
        raise FileExistsError(f"Handover folder already exists: {final_dir}")

    staging_dir = Path(tempfile.mkdtemp(prefix=f".{run_id}_", dir=HANDOVER_DIR))
    try:
        files = {}
        for entry in collection_logs:
            name = entry["table_or_file_name"]
            source = OUTPUT_DIR / f"{name}.json"
            target = staging_dir / f"{name}.json"
            expected_hash = entry["validation_results"]["source_sha256"]
            expected_count = entry["records_extracted"]

            # Confirm the source has not changed since validation.
            source_bytes = source.read_bytes()
            if hashlib.sha256(source_bytes).hexdigest() != expected_hash:
                raise ValueError(f"{name}.json changed after validation; handover blocked.")

            target.write_bytes(source_bytes)
            actual_hash = hashlib.sha256(target.read_bytes()).hexdigest()
            if actual_hash != expected_hash:
                raise IOError(f"Checksum verification failed for {name}.json")

            copied_records = json_util.loads(target.read_text(encoding="utf-8"))
            if not isinstance(copied_records, list) or len(copied_records) != expected_count:
                raise ValueError(f"Record count changed while copying {name}.json")

            files[name] = {
                "filename": f"{name}.json",
                "records": expected_count,
                "sha256": actual_hash,
            }

        manifest = {
            "pipeline_run_id": run_id,
            "handover_status": (
                "VALIDATED" if total_flagged == 0 else "ACCEPTED_WITH_WARNINGS"
            ),
            "rejection_rate_percent": rejection_rate_percent,
            "collection_rejection_thresholds_percent": COLLECTION_THRESHOLDS_PERCENT,
            "invalid_raw_records": total_flagged,
            "source_type": "LOCAL_JSON",
            "created_at": timestamp(),
            "total_records": sum(f["records"] for f in files.values()),
            "files": files,
            "note": (
                "This is an uncleaned raw-data snapshot. Any flagged records "
                "must be rejected by data_cleaning.py; this is NOT approval "
                "for direct database loading or Transformation Acceptance."
            ),
        }
        (staging_dir / "handover_manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

        # Publish the complete batch in a single rename (same filesystem).
        os.replace(staging_dir, final_dir)
        return final_dir
    finally:
        if staging_dir.exists():
            shutil.rmtree(staging_dir)


def create_failed_extraction_quarantine(
    run_id, collection_logs, total_flagged, rejection_rate_percent, error_message
):
    """Preserve a failed extraction batch in data/quarantine/extraction/<run_id>/.

    Keeps failed extractions strictly separated from validated handovers
    (data/handover/extraction/) so downstream stages remain blocked.
    """
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    final_dir = QUARANTINE_DIR / run_id
    if final_dir.exists():
        raise FileExistsError(f"Quarantine folder already exists: {final_dir}")

    staging_dir = Path(tempfile.mkdtemp(prefix=f".{run_id}_", dir=QUARANTINE_DIR))
    try:
        files = {}
        for entry in collection_logs:
            name = entry["table_or_file_name"]
            source = OUTPUT_DIR / f"{name}.json"
            copied = False
            if source.is_file():
                target = staging_dir / f"{name}.json"
                shutil.copy2(source, target)
                copied = True
            files[name] = {
                "filename": f"{name}.json",
                "copied_to_quarantine": copied,
                "extraction_status": entry.get("extraction_status"),
                "records_read": entry.get("records_read", 0),
                "records_rejected": entry.get("records_rejected", 0),
                "error_message": entry.get("error_message"),
            }

        manifest = {
            "pipeline_run_id": run_id,
            "extraction_status": "FAILED",
            "quarantined_at": timestamp(),
            "rejection_rate_percent": rejection_rate_percent,
            "invalid_raw_records": total_flagged,
            "error_message": error_message,
            "files": files,
        }
        (staging_dir / "failed_extraction_manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        os.replace(staging_dir, final_dir)
        return final_dir
    finally:
        if staging_dir.exists():
            shutil.rmtree(staging_dir)


def validate_local_json():
    """Validate each raw JSON file using its collection-specific threshold.

    - students, sections, subjects, assessments: 0 invalid records permitted.
    - assessmentScores: up to and including 0.3% invalid permitted.
    Missing files, unparseable JSON, and non-array JSON always fail.
    If any file fails, the entire batch fails and no handover is created.
    """
    run_id = (
        f"EXT_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}_"
        f"{uuid.uuid4().hex[:6]}"
    )
    started = time.monotonic()
    started_at = timestamp()

    print(f"Starting raw JSON validation run: {run_id}")
    print(f"Source: {OUTPUT_DIR} (MongoDB is NOT accessed)")
    print("Required-field rejection limits: 0% for students, sections, subjects, assessments")
    print(f"assessmentScores invalid-record limit: {MAX_SCORE_REJECTION_RATE_PERCENT}%")

    try:
        collection_logs = [extract_collection(name, run_id) for name in COLLECTIONS]
        total_read = sum(item["records_read"] for item in collection_logs)
        total_saved = sum(item["records_extracted"] for item in collection_logs)
        total_flagged = sum(item["records_rejected"] for item in collection_logs)
        batch_rate = rejection_rate_percent(total_flagged, total_read)

        for item in collection_logs:
            name = item["table_or_file_name"]
            read = item["records_read"]
            bad = item["records_rejected"]
            file_loaded = item["validation_results"].get("extraction_completed") is True
            rate = rejection_rate_percent(bad, read)
            threshold_passed = collection_passes_threshold(name, bad, read)
            is_accepted = file_loaded and threshold_passed
            threshold = COLLECTION_THRESHOLDS_PERCENT[name]

            item["extraction_status"] = "SUCCESS" if is_accepted else "FAILED"
            item["validation_results"].update({
                "rejection_rate_percent": rate,
                "rejection_threshold_percent": threshold,
                "rejection_rate_within_threshold": threshold_passed,
                "rejection_policy": (
                    "ALLOW_UP_TO_0_3_PERCENT" if name == TOLERANT_COLLECTION
                    else "ZERO_INVALID_RECORDS"
                ),
            })

            if file_loaded and bad:
                if is_accepted:
                    item["warning_message"] = (
                        f"{bad} invalid assessment score record(s) ({rate}%) are "
                        f"within the {threshold}% limit. Data Cleaning must reject them."
                    )
                else:
                    item["error_message"] = (
                        f"{name} has {bad} invalid record(s) ({rate}%), "
                        f"exceeding its {threshold}% rejection limit."
                    )

            write_log(item)
            print(
                f"{name}: read={read}, saved={item['records_extracted']}, "
                f"flagged={bad}, rejection_rate={rate:.6f}%, "
                f"limit={threshold}%, status={item['extraction_status']}"
            )
            quality = item["validation_results"]
            print("  VALIDATION COUNTERS (exact names):")
            if quality.get("extraction_completed"):
                for key in (
                    "missing_field_count", "missing_identifier_count",
                    "duplicate_id_count", "invalid_structure_count", "invalid_record_count",
                ):
                    print(f"    {key} = {quality.get(key, 0)}")
            else:
                print("    unavailable: source file could not be validated")
            print(
                "  Missing REQUIRED field values: "
                f"{quality.get('missing_field_count', 0)} "
                f"in {quality.get('missing_required_records_count', 0)} record(s)"
            )
            print(
                "  Required fields missing by name: "
                f"{format_field_counts(quality.get('missing_required_fields_by_name', {}))}"
            )
            print(
                "  Other validation issues: "
                f"missing identifiers={quality.get('missing_identifier_count', 0)}, "
                f"duplicate IDs={quality.get('duplicate_id_count', 0)}, "
                f"invalid structures={quality.get('invalid_structure_count', 0)}"
            )
            if item["error_message"]:
                print(f"  Reason: {item['error_message']}")
            if item.get("warning_message"):
                print(f"  Warning: {item['warning_message']}")

        all_collections_passed = all(
            item["extraction_status"] == "SUCCESS" for item in collection_logs
        )

        handover_path = None
        handover_error = None
        quarantine_path = None
        if all_collections_passed:
            try:
                handover_path = create_validated_handover(
                    run_id, collection_logs, total_flagged, batch_rate
                )
                print(f"Validated raw-data handover saved: {handover_path}")
            except (OSError, ValueError) as error:
                handover_error = str(error)
                print(f"Handover failed: {handover_error}")
        else:
            print("One or more collections failed their individual rejection rule.")
            print("No handover folder was created.")

        successful = all_collections_passed and handover_path is not None
        if successful:
            error_message = None
        elif handover_error:
            error_message = f"Validated handover could not be created: {handover_error}"
        else:
            error_message = (
                "One or more raw JSON files failed validation; "
                "strict collections require 0 invalid records, and "
                "assessmentScores allows at most 0.3%. Handover is blocked."
            )

        if not successful:
            try:
                quarantine_path = create_failed_extraction_quarantine(
                    run_id, collection_logs, total_flagged, batch_rate, error_message
                )
                print(f"Failed raw-data quarantined: {quarantine_path}")
            except OSError as q_error:
                print(f"Warning: could not quarantine failed extraction: {q_error}")

        summary = {
            "pipeline_run_id": run_id,
            "table_or_file_name": "PIPELINE_SUMMARY",
            "source_type": "LOCAL_JSON",
            "extraction_start_timestamp": started_at,
            "extraction_end_timestamp": timestamp(),
            "extraction_status": "SUCCESS" if successful else "FAILED",
            "records_read": total_read,
            "records_extracted": total_saved,
            "records_rejected": total_flagged,
            "extraction_window": "FULL",
            "validation_results": {
                "source_connection": OUTPUT_DIR.is_dir(),
                "required_collections": all(
                    (OUTPUT_DIR / f"{name}.json").is_file() for name in COLLECTIONS
                ),
                "all_collections_completed": len(collection_logs) == len(COLLECTIONS),
                "all_collection_checks_passed": all_collections_passed,
                "handover_created": handover_path is not None,
                "quarantine_created": quarantine_path is not None,
                "rejection_rate_percent": batch_rate,
                "collection_rejection_thresholds_percent": COLLECTION_THRESHOLDS_PERCENT,
                "invalid_raw_records": total_flagged,
            },
            "handover_directory": str(handover_path) if handover_path else None,
            "handover_manifest": (
                str(handover_path / "handover_manifest.json") if handover_path else None
            ),
            "quarantine_directory": str(quarantine_path) if quarantine_path else None,
            "quarantine_manifest": (
                str(quarantine_path / "failed_extraction_manifest.json")
                if quarantine_path else None
            ),
            "warning_message": (
                f"{total_flagged} invalid assessment score record(s) are "
                f"within the {MAX_SCORE_REJECTION_RATE_PERCENT}% score-file threshold; "
                "Data Cleaning must reject them."
                if successful and total_flagged else None
            ),
            "error_message": error_message,
            "extraction_duration_seconds": round(time.monotonic() - started, 3),
        }
        write_log(summary)

        print(f"Total records read: {total_read}")
        print(f"Total records saved: {total_saved}")
        print(f"Total records flagged: {total_flagged}")
        print(
            "Total missing REQUIRED field values: "
            f"{sum(item['validation_results'].get('missing_field_count', 0) for item in collection_logs)}"
        )
        print(f"Overall invalid-record rate (informational): {batch_rate:.6f}%")
        print(f"Run ID: {run_id}")
        print(f"Extraction status: {summary['extraction_status']}")
        if successful and total_flagged:
            print("Accepted WITH WARNINGS: Data Cleaning must remove invalid score records.")
        elif successful:
            print("All local JSON extraction and logging checks passed.")
        else:
            print(f"Reason: {error_message}")
        return successful

    except Exception as error:
        write_log({
            "pipeline_run_id": run_id,
            "table_or_file_name": "PIPELINE_ERROR",
            "source_type": "LOCAL_JSON",
            "extraction_start_timestamp": started_at,
            "extraction_end_timestamp": timestamp(),
            "extraction_status": "FAILED",
            "records_read": 0,
            "records_extracted": 0,
            "records_rejected": 0,
            "extraction_window": "FULL",
            "validation_results": {"pipeline_completed": False},
            "error_message": str(error),
            "extraction_duration_seconds": round(time.monotonic() - started, 3),
        })
        raise



@flow(name="EduLite Assessment Analytics ETL - Extraction")
def extraction_flow():
    """Keep Prefect's Failed state without throwing on expected invalid data."""
    passed = validate_local_json()
    if not passed:
        if Failed is not None:
            return Failed(message="Raw JSON validation failed; handover blocked.")
        return "FAILED"
    return "SUCCESS"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--local", action="store_true",
        help="Validate the files without connecting to the Prefect server.",
    )
    group.add_argument(
        "--serve", action="store_true",
        help="Serve the daily Prefect deployment instead of running once.",
    )
    args = parser.parse_args()

    if args.serve:
        extraction_flow.serve(
            name="edulite-daily-extraction",
            cron="0 16 * * *",
            tags=["edulite", "extraction", "daily"],
        )
        return 0

    if args.local or Failed is None:
        passed = validate_local_json()
    else:
        # Prefect reports FAILED on invalid input. return_state=True prevents
        # the exception from being raised again in the command-line caller.
        state = extraction_flow(return_state=True)
        passed = state.is_completed()

    print(f"\nFINAL EXTRACTION STATUS: {'SUCCESS' if passed else 'FAILED'}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
