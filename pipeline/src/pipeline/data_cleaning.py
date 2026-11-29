import json
from datetime import datetime, timezone
from pathlib import Path

from bson import json_util

if __package__:
    from .extraction_handover import load_verified_handover
else:
    from extraction_handover import load_verified_handover

if __package__:
    from .validation_counter_report import count_batch, print_counter_report
else:
    from validation_counter_report import count_batch, print_counter_report

# --------------------------------------------------
# PATHS AND CONFIGURATION
# --------------------------------------------------

PIPELINE_DIR = Path(__file__).resolve().parents[2]
CLEAN_DIR = PIPELINE_DIR / "data" / "cleaned"
LOG_DIR = PIPELINE_DIR / "data" / "logs"

CLEANING_LOG = LOG_DIR / "cleaning_logs.jsonl"
REJECTED_LOG = LOG_DIR / "rejected_records.jsonl"

COLLECTIONS = [
    "sections",
    "subjects",
    "students",
    "assessments",
    "assessmentScores",
]

REQUIRED_FIELDS = {
    "sections": ["_id", "name"],
    "subjects": ["_id", "name"],
    "students": ["_id", "name", "grade", "sectionId"],
    "assessments": ["_id", "name", "subjectId", "totalItems"],
    "assessmentScores": [
        "_id", "studentId", "assessmentId", "score"
    ],
}


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def value_text(value):
    """Comparable representation for ObjectId and other values."""
    return str(value) if value is not None else ""


def missing(value):
    return value is None or (
        isinstance(value, str) and not value.strip()
    )


def valid_integer(value):
    return isinstance(value, int) and not isinstance(value, bool)


def load_raw_files():
    """Read the latest verified extraction handover, not data/raw/."""
    run_id, data, _, handover_dir = load_verified_handover()
    return data, run_id, handover_dir


def log_rejection(table, index, record, reasons):
    """Log each rejected record without copying all student data."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    entry = {
        "timestamp": timestamp(),
        "table": table,
        "record_index": index,
        "record_id": value_text(record.get("_id")),
        "reasons": reasons,
        "action": "REJECTED_FROM_CLEAN_OUTPUT",
    }

    with REJECTED_LOG.open("a", encoding="utf-8") as file:
        file.write(json.dumps(entry, ensure_ascii=False) + "\n")


def clean_name_fields(record):
    """Rule S-01: trim leading/trailing whitespace from names."""
    result = dict(record)

    if isinstance(result.get("name"), str):
        result["name"] = result["name"].strip()

    return result


def validate_required_fields(table, record):
    reasons = []

    for field in REQUIRED_FIELDS[table]:
        if field not in record or missing(record.get(field)):
            reasons.append(f"C-01: Missing required value: {field}")

    return reasons


def validate_numeric_fields(table, record):
    reasons = []

    if table == "students":
        value = record.get("grade")
        if not missing(value):
            if not valid_integer(value):
                reasons.append("C-03: Grade must be an integer")
            elif value <= 0:
                reasons.append("C-04: Grade must be greater than zero")

    elif table == "assessments":
        value = record.get("totalItems")
        if not missing(value):
            if not valid_integer(value):
                reasons.append("C-03: totalItems must be an integer")
            elif value <= 0:
                reasons.append("C-04: totalItems must be greater than zero")

    elif table == "assessmentScores":
        value = record.get("score")
        if not missing(value):
            if not valid_integer(value):
                reasons.append("C-03: Score must be an integer")
            elif value < 0:
                reasons.append("C-04: Score cannot be negative")

    return reasons


def missing_field_summary(table, records):
    """Count absent/null/blank required values before Cleaning removes rows."""
    counts = {}
    affected_records = 0
    for record in records:
        if not isinstance(record, dict):
            continue
        missing_in_record = False
        for field in REQUIRED_FIELDS[table]:
            if field not in record or missing(record.get(field)):
                counts[field] = counts.get(field, 0) + 1
                missing_in_record = True
        affected_records += int(missing_in_record)
    return {
        "missing_required_field_values": sum(counts.values()),
        "records_with_missing_required": affected_records,
        "missing_required_by_field": counts,
        "missing_optional_date": (
            sum(
                "date" not in record or missing(record.get("date"))
                for record in records if isinstance(record, dict)
            ) if table == "assessments" else 0
        ),
    }


def clean_collection(table, records):
    """Trim names, validate fields, and keep the first unique ID."""
    cleaned = []
    seen_ids = set()
    rejected_count = 0

    for index, original in enumerate(records):
        if not isinstance(original, dict):
            log_rejection(table, index, {}, ["C-00: Invalid record structure (not an object)"])
            rejected_count += 1
            continue
        record = clean_name_fields(original)
        reasons = validate_required_fields(table, record)
        reasons.extend(validate_numeric_fields(table, record))

        identifier = record.get("_id")
        identifier_key = value_text(identifier)

        # C-02: keep the first record for each non-missing _id.
        if identifier is not None and identifier_key:
            if identifier_key in seen_ids:
                reasons.append(
                    "C-02: Duplicate _id; first occurrence is retained"
                )
            else:
                seen_ids.add(identifier_key)

        if reasons:
            log_rejection(table, index, original, reasons)
            rejected_count += 1
            continue

        cleaned.append(record)

    return cleaned, rejected_count


def reject_orphans(table, records, field, valid_parent_ids):
    """C-05: reject records whose required parent reference is missing."""
    kept = []
    rejected_count = 0

    for index, record in enumerate(records):
        reference = value_text(record.get(field))

        if reference not in valid_parent_ids:
            log_rejection(
                table,
                index,
                record,
                [f"C-05: {field} does not match an existing parent record"],
            )
            rejected_count += 1
        else:
            kept.append(record)

    return kept, rejected_count


def main():
    print("STARTED: Data Cleaning (verified Extraction handover)", flush=True)
    print(f"Expected Cleaning log: {CLEANING_LOG}", flush=True)
    started = timestamp()
    CLEAN_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    raw_data, extraction_run_id, handover_dir = load_raw_files()
    handover_validation_counters = count_batch(raw_data, REQUIRED_FIELDS)
    cleaned_data = {}
    summary = {}
    input_missing = {
        table: missing_field_summary(table, raw_data[table])
        for table in COLLECTIONS
    }

    # Start a fresh rejection log for this run.
    # The summary log remains append-only.
    REJECTED_LOG.write_text("", encoding="utf-8")

    # First clean independent parent collections.
    for table in ["sections", "subjects"]:
        cleaned, rejected = clean_collection(table, raw_data[table])
        cleaned_data[table] = cleaned
        summary[table] = {
            "input_records": len(raw_data[table]),
            "clean_records": len(cleaned),
            "rejected_records": rejected,
        }

    # Clean students, then validate their section references.
    students, rejected = clean_collection(
        "students", raw_data["students"]
    )
    summary["students"] = {
        "input_records": len(raw_data["students"]),
        "clean_records_before_references": len(students),
        "rejected_records": rejected,
    }

    valid_section_ids = {
        value_text(row["_id"]) for row in cleaned_data["sections"]
    }
    students, orphan_count = reject_orphans(
        "students", students, "sectionId", valid_section_ids
    )
    summary["students"]["rejected_records"] += orphan_count
    summary["students"]["clean_records"] = len(students)
    cleaned_data["students"] = students

    # Clean assessments and validate subject references.
    assessments, rejected = clean_collection(
        "assessments", raw_data["assessments"]
    )
    summary["assessments"] = {
        "input_records": len(raw_data["assessments"]),
        "clean_records_before_references": len(assessments),
        "rejected_records": rejected,
    }

    valid_subject_ids = {
        value_text(row["_id"]) for row in cleaned_data["subjects"]
    }
    assessments, orphan_count = reject_orphans(
        "assessments", assessments, "subjectId", valid_subject_ids
    )
    summary["assessments"]["rejected_records"] += orphan_count
    summary["assessments"]["clean_records"] = len(assessments)
    cleaned_data["assessments"] = assessments

    # Clean assessment scores and validate student/assessment references.
    scores, rejected = clean_collection(
        "assessmentScores", raw_data["assessmentScores"]
    )
    summary["assessmentScores"] = {
        "input_records": len(raw_data["assessmentScores"]),
        "clean_records_before_references": len(scores),
        "rejected_records": rejected,
    }

    valid_student_ids = {
        value_text(row["_id"]) for row in cleaned_data["students"]
    }
    scores, orphan_students = reject_orphans(
        "assessmentScores", scores, "studentId", valid_student_ids
    )

    valid_assessment_ids = {
        value_text(row["_id"]) for row in cleaned_data["assessments"]
    }
    scores, orphan_assessments = reject_orphans(
        "assessmentScores", scores, "assessmentId",
        valid_assessment_ids
    )

    summary["assessmentScores"]["rejected_records"] += (
        orphan_students + orphan_assessments
    )

    # Reject scores greater than their assessment's total items.
    assessment_totals = {
        value_text(row["_id"]): row["totalItems"]
        for row in cleaned_data["assessments"]
    }
    valid_scores = []

    for index, record in enumerate(scores):
        total = assessment_totals.get(
            value_text(record.get("assessmentId"))
        )

        if valid_integer(total) and record["score"] > total:
            log_rejection(
                "assessmentScores",
                index,
                record,
                ["C-04: Score exceeds assessment totalItems"],
            )
            summary["assessmentScores"]["rejected_records"] += 1
        else:
            valid_scores.append(record)

    cleaned_data["assessmentScores"] = valid_scores
    summary["assessmentScores"]["clean_records"] = len(valid_scores)

    # Preserve missing-field detail in the append-only Cleaning log.
    for table in COLLECTIONS:
        summary[table].update(input_missing[table])

    # Save each cleaned collection separately from raw files.
    for table, records in cleaned_data.items():
        output_path = CLEAN_DIR / f"{table}.json"
        output_path.write_text(
            json_util.dumps(records, indent=2),
            encoding="utf-8",
        )

    finished = timestamp()
    log_entry = {
        "cleaning_run_id": (
            f"CLN_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        ),
        "extraction_run_id": extraction_run_id,
        "source_handover_directory": str(handover_dir),
        "start_timestamp": started,
        "end_timestamp": finished,
        "status": "SUCCESS",
        "summary": summary,
        "cleaned_output_directory": "data/cleaned",
        "rejected_records_log": "data/logs/rejected_records.jsonl",
    }

    with CLEANING_LOG.open("a", encoding="utf-8") as file:
        file.write(json.dumps(log_entry, ensure_ascii=False) + "\n")
    print(f"Cleaning log appended: {CLEANING_LOG}", flush=True)

    print_counter_report("DATA CLEANING - INPUT HANDOVER VALIDATION COUNTERS", handover_validation_counters)
    print_counter_report(
        "DATA CLEANING - CLEANED OUTPUT VALIDATION COUNTERS",
        count_batch(cleaned_data, REQUIRED_FIELDS),
    )
    print("\nDATA CLEANING - MISSING FIELDS AND REJECTIONS")
    print(f"Verified Extraction handover: {handover_dir}")
    for table in COLLECTIONS:
        counts = summary[table]
        field_details = ", ".join(
            f"{field}={count}"
            for field, count in sorted(counts["missing_required_by_field"].items())
        ) or "none"
        print(
            f"{table}: input={counts['input_records']}, "
            f"clean={counts['clean_records']}, "
            f"rejected={counts['rejected_records']}"
        )
        print(
            f"  Missing required values={counts['missing_required_field_values']} "
            f"in {counts['records_with_missing_required']} record(s); "
            f"by field: {field_details}"
        )
        if table == "assessments":
            print(
                f"  Missing optional date={counts['missing_optional_date']} "
                "(not rejected solely for this)"
            )
    print(
        "CLEANING TOTALS: "
        f"input={sum(row['input_records'] for row in summary.values())}, "
        f"clean={sum(row['clean_records'] for row in summary.values())}, "
        f"rejected={sum(row['rejected_records'] for row in summary.values())}, "
        f"missing_required_field_values={sum(row['missing_required_field_values'] for row in summary.values())}"
    )
    print("Note: missing-field values and rejected-record counts are different metrics.")
    print(f"Clean files saved in: {CLEAN_DIR}")
    print(f"Rejected records logged in: {REJECTED_LOG}")


if __name__ == "__main__":
    main()
