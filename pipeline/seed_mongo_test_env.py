import os
import sys
import types
from pathlib import Path

from bson import json_util
from dotenv import load_dotenv
from pymongo import MongoClient

PIPELINE_DIR = Path(__file__).resolve().parent
SRC_DIR = PIPELINE_DIR / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
if str(PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(PIPELINE_DIR))


def _ensure_prefect_importable():
    try:
        import prefect  # noqa: F401
        from prefect import flow, task  # noqa: F401
    except ImportError:
        stub = types.ModuleType("prefect")

        def _decorator(*d_args, **d_kwargs):
            def wrap(func):
                func.fn = func
                return func

            if len(d_args) == 1 and callable(d_args[0]) and not d_kwargs:
                return wrap(d_args[0])
            return wrap

        stub.flow = _decorator
        stub.task = _decorator
        sys.modules["prefect"] = stub


_ensure_prefect_importable()

import run_etl_demo

PROTECTED_DATABASES = {
    "edulite",
    "edulite_demo_success",
    "edulite_demo_failed",
    "admin",
    "local",
    "config",
}

TEST_DATABASE_MAPPING = {
    "edulite_test_ds1_valid": "dataset1_grade4_valid",
    "edulite_test_ds1_failed": "dataset1_grade4_failed",
    "edulite_test_ds2_valid": "dataset2_grade6_valid",
    "edulite_test_ds2_failed": "dataset2_grade6_failed",
}


def seed_all_test_databases():
    load_dotenv(PIPELINE_DIR / ".env")
    mongo_uri = os.getenv("MONGO_URI")
    if not mongo_uri:
        raise ValueError("MONGO_URI must be set in pipeline/.env")

    datasets = run_etl_demo.prepare_all_datasets()
    seeded_summary = {}

    with MongoClient(mongo_uri, serverSelectionTimeoutMS=10000) as client:
        client.admin.command("ping")

        for db_name, dataset_key in TEST_DATABASE_MAPPING.items():
            if db_name in PROTECTED_DATABASES:
                raise RuntimeError(f"Refusing to modify protected database: {db_name}")

            db = client[db_name]
            payload = datasets[dataset_key]
            col_counts = {}

            for col_name, raw_records in payload.items():
                col = db[col_name]
                col.delete_many({})

                # MongoDB enforces unique _id per collection, so deduplicate _id
                # before inserting into Atlas while preserving all other injected errors
                # (missing fields, wrong types, negative/excessive scores, broken FKs, owner mismatch).
                seen_ids = set()
                docs_to_insert = []
                for rec in raw_records:
                    doc = json_util.loads(json_util.dumps(rec))
                    rid = str(doc.get("_id"))
                    if rid in seen_ids:
                        continue
                    seen_ids.add(rid)
                    docs_to_insert.append(doc)

                if docs_to_insert:
                    col.insert_many(docs_to_insert, ordered=False)
                col_counts[col_name] = col.count_documents({})

            seeded_summary[db_name] = col_counts
            print(f"[SEEDED] {db_name}: {col_counts}")

    return seeded_summary


if __name__ == "__main__":
    seed_all_test_databases()
    print("All 4 isolated MongoDB Atlas test databases seeded successfully.")
