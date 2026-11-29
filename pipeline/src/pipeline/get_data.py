"""Stage 0: Fetch MongoDB collections into data/raw/*.json (NO validation).

Use from the EduLITE project root (with your usual .env):
    uv run python src/pipeline/get_data.py
    uv run python src/pipeline/get_data.py --database edulite_demo_success

This stage copies data FROM MongoDB to local JSON files. It NEVER changes the
MongoDB database and does not mark a batch as validated or ready for handover.
For custom local JSON tests, SKIP this stage and edit data/raw/ directly.
"""

import argparse
import os
import tempfile
from pathlib import Path

from bson import json_util
from dotenv import load_dotenv
from pymongo import MongoClient

PIPELINE_DIR = Path(__file__).resolve().parents[2]
load_dotenv(PIPELINE_DIR / ".env")

OUTPUT_DIR = PIPELINE_DIR / "data" / "raw"
COLLECTIONS = (
    "students", "sections", "subjects", "assessments", "assessmentScores"
)


def get_data(database_name=None):
    """Fetch five MongoDB collections and write their raw JSON snapshots."""
    mongo_uri = os.getenv("MONGO_URI")
    database_name = database_name or os.getenv("MONGO_DATABASE")

    if not mongo_uri or not database_name:
        raise ValueError("MONGO_URI and MONGO_DATABASE must be set in .env/environment.")

    # Fetch all data before modifying any existing local raw files.
    snapshots = {}
    with MongoClient(mongo_uri, serverSelectionTimeoutMS=10000) as client:
        client.admin.command("ping")
        database = client[database_name]
        print(f"MongoDB connected. Source database: {database_name}")

        available = set(database.list_collection_names())
        missing = set(COLLECTIONS) - available
        if missing:
            raise ValueError(f"Required MongoDB collections are missing: {sorted(missing)}")

        for collection_name in COLLECTIONS:
            records = list(database[collection_name].find({}))
            snapshots[collection_name] = json_util.dumps(records, indent=2)
            print(f"Fetched {collection_name}: {len(records)} records")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    # Stage snapshots first to avoid half-written files if fetching fails.
    with tempfile.TemporaryDirectory(prefix="edulite_fetch_", dir=PIPELINE_DIR / "data") as temp_dir:
        staging = Path(temp_dir)
        for name, content in snapshots.items():
            (staging / f"{name}.json").write_text(content, encoding="utf-8")
        for name in COLLECTIONS:
            (staging / f"{name}.json").replace(OUTPUT_DIR / f"{name}.json")

    print(f"MongoDB fetch completed. Raw JSON saved in: {OUTPUT_DIR}")
    print("NEXT: Run extraction.py to validate the local raw JSON files.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database", default=None,
        help="Optional MongoDB source database override (does not modify .env).",
    )
    args = parser.parse_args()
    get_data(args.database)


if __name__ == "__main__":
    main()
