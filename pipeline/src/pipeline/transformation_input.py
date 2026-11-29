import json
import time
from datetime import datetime, timezone
from pathlib import Path

if __package__:
    from .extraction_handover import load_verified_handover
else:
    from extraction_handover import load_verified_handover

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

PIPELINE_DIR = Path(__file__).resolve().parents[2]

LOG_DIR = PIPELINE_DIR / "data" / "logs"

EXTRACTION_LOG = LOG_DIR / "extraction_logs.jsonl"
TRANSFORMATION_LOG = LOG_DIR / "transformation_logs.jsonl"

COLLECTIONS = [
    "students",
    "sections",
    "subjects",
    "assessments",
    "assessmentScores",
]


def timestamp():
    """Return the current UTC timestamp."""
    return datetime.now(timezone.utc).isoformat()


def write_log(metadata):
    """Append one JSON object to the transformation log."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    with TRANSFORMATION_LOG.open("a", encoding="utf-8") as file:
        file.write(json.dumps(metadata, ensure_ascii=False) + "\n")


def load_batch():
    """Load and verify the latest SUCCESSFUL extraction handover snapshot.

    The latest Extraction attempt must have succeeded. Files are read from
    data/handover/extraction/<run_id>/, never mutable data/raw/.
    """
    return load_verified_handover()


def transformation_input_flow():
    """Prepare the extracted batch for transformation."""
    start_clock = time.monotonic()
    start_timestamp = timestamp()
    run_id = None

    metadata = {
        "transformation_run_id": None,
        "extraction_run_id": None,
        "stage": "TRANSFORMATION_INPUT",
        "input_files": [],
        "batch_window": "FULL",
        "start_timestamp": start_timestamp,
        "end_timestamp": None,
        "status": "FAILED",
        "record_counts": {},
        "total_records_received": 0,
        "error_message": None,
        "duration_seconds": None,
    }

    try:
        run_id, batch, record_counts, handover_dir = load_batch()

        metadata["extraction_run_id"] = run_id
        metadata["transformation_run_id"] = (
            f"TRF_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        )
        metadata["input_files"] = [
            str(handover_dir / f"{name}.json") for name in COLLECTIONS
        ]
        metadata["source_handover_directory"] = str(handover_dir)
        metadata["record_counts"] = record_counts
        metadata["total_records_received"] = sum(
            record_counts.values()
        )
        metadata["status"] = "SUCCESS"

        print("Extraction handover verified (counts and SHA-256 checksums).")
        print(f"Source: {handover_dir}")
        print(f"Extraction run ID: {run_id}")

        for collection_name, records in batch.items():
            print(f"{collection_name}: {len(records)} records")

        print(
            "Total records received:",
            metadata["total_records_received"],
        )
        print("Input batch is ready for transformation.")

        # The batch is loaded and validated here.
        # Cleaning, standardization, calculations, and database
        # loading will be added in later transformation steps.

    except Exception as error:
        metadata["error_message"] = str(error)
        raise

    finally:
        metadata["end_timestamp"] = timestamp()
        metadata["duration_seconds"] = round(
            time.monotonic() - start_clock, 3
        )
        write_log(metadata)


if __name__ == "__main__":
    transformation_input_flow()