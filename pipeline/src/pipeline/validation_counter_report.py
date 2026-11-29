from bson import json_util

COUNTER_NAMES = (
    "missing_field_count",
    "missing_identifier_count",
    "duplicate_id_count",
    "invalid_structure_count",
    "invalid_record_count",
)

REQUIRED_IDENTIFIERS = {
    "students": ("_id", "sectionId"),
    "sections": ("_id",),
    "subjects": ("_id",),
    "assessments": ("_id", "subjectId"),
    "assessmentScores": ("_id", "studentId", "assessmentId"),
}


def _missing(value):
    return value is None or (isinstance(value, str) and not value.strip())


def calculate_validation_counters(table, records, required_fields):
    """Count issue occurrences; invalid_record_count counts affected rows."""
    results = {key: 0 for key in COUNTER_NAMES}
    seen_ids = set()
    for record in records:
        if not isinstance(record, dict):
            results["invalid_structure_count"] += 1
            results["invalid_record_count"] += 1
            continue
        invalid = False
        for field in required_fields:
            if field not in record or _missing(record.get(field)):
                results["missing_field_count"] += 1
                invalid = True
        for field in REQUIRED_IDENTIFIERS[table]:
            if field not in record or _missing(record.get(field)):
                results["missing_identifier_count"] += 1
                invalid = True
        record_id = record.get("_id")
        if record_id is not None:
            key = json_util.dumps(record_id)
            if key in seen_ids:
                results["duplicate_id_count"] += 1
                invalid = True
            else:
                seen_ids.add(key)
        if invalid:
            results["invalid_record_count"] += 1
    return results


def count_batch(data, required_fields_map):
    return {
        table: calculate_validation_counters(table, data[table], fields)
        for table, fields in required_fields_map.items()
    }


def print_counter_report(title, counters):
    """Print exactly the five requested variable names per file and totals."""
    print(f"\n{title}", flush=True)
    for table, counts in counters.items():
        print(f"  {table}:", flush=True)
        for key in COUNTER_NAMES:
            print(f"    {key} = {counts[key]}", flush=True)
    print("  TOTAL:", flush=True)
    for key in COUNTER_NAMES:
        print(f"    {key} = {sum(c[key] for c in counters.values())}", flush=True)
