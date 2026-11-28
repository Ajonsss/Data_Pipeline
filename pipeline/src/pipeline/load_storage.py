import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import Column, Float, Integer, MetaData, String, Table, create_engine, select

from pipeline.transformation_acceptance import verify_load_eligibility

PIPELINE_DIR = Path(__file__).resolve().parents[2]
STORAGE_DIR = PIPELINE_DIR / "data" / "storage"
CSV_DIR = STORAGE_DIR / "csv"
DB_PATH = STORAGE_DIR / "edulite_warehouse.db"


def get_warehouse_tables(metadata: MetaData):
    term_grades_table = Table(
        "term_grade_results",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("dataset_name", String, nullable=False),
        Column("run_id", String, nullable=False),
        Column("student_id", String, nullable=False),
        Column("student_name", String, nullable=False),
        Column("grade_level", Integer, nullable=False),
        Column("section_name", String, nullable=False),
        Column("subject_id", String, nullable=False),
        Column("subject_name", String, nullable=False),
        Column("term", Integer, nullable=False),
        Column("status", String, nullable=False),
        Column("written_work_pct", Float, nullable=True),
        Column("performance_task_pct", Float, nullable=True),
        Column("summative_test_pct", Float, nullable=True),
        Column("initial_grade", Float, nullable=True),
        Column("term_grade_status", String, nullable=False),
        Column("loaded_at", String, nullable=False),
    )

    student_subjects_table = Table(
        "student_subject_results",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("dataset_name", String, nullable=False),
        Column("run_id", String, nullable=False),
        Column("student_id", String, nullable=False),
        Column("student_name", String, nullable=False),
        Column("grade_level", Integer, nullable=False),
        Column("section_name", String, nullable=False),
        Column("subject_id", String, nullable=False),
        Column("subject_name", String, nullable=False),
        Column("term1_initial_grade", Float, nullable=True),
        Column("term2_initial_grade", Float, nullable=True),
        Column("term3_initial_grade", Float, nullable=True),
        Column("average_initial_grade", Float, nullable=True),
        Column("final_grade_status", String, nullable=False),
        Column("loaded_at", String, nullable=False),
    )

    return term_grades_table, student_subjects_table


def load_approved_batch(run_id: str, dataset_name: str, reset_db: bool = False):
    """
    Verify load eligibility via transformation_acceptance.verify_load_eligibility,
    then load approved transformed data into CSV files and SQLite (via SQLAlchemy).
    """
    manifest = verify_load_eligibility(run_id)

    CSV_DIR.mkdir(parents=True, exist_ok=True)
    STORAGE_DIR.mkdir(parents=True, exist_ok=True)

    output_map = {
        item["filename"]: Path(item["path"])
        for item in manifest["output_files"]
    }

    term_records = json.loads(
        output_map["term_grade_results.json"].read_text(encoding="utf-8")
    )
    subject_records = json.loads(
        output_map["student_subject_results.json"].read_text(encoding="utf-8")
    )

    loaded_at = datetime.now(timezone.utc).isoformat()

    # 1. Flatten and write CSV files
    term_rows = []
    for rec in term_records:
        comp = rec.get("components", {})
        term_rows.append({
            "dataset_name": dataset_name,
            "run_id": run_id,
            "student_id": rec["student_id"],
            "student_name": rec["student_name"],
            "grade_level": rec["grade_level"],
            "section_name": rec["section_name"],
            "subject_id": rec["subject_id"],
            "subject_name": rec["subject_name"],
            "term": rec["term"],
            "status": rec["status"],
            "written_work_pct": comp.get("written_work", {}).get("percentage"),
            "performance_task_pct": comp.get("performance_task", {}).get("percentage"),
            "summative_test_pct": comp.get("summative_test", {}).get("component_percentage"),
            "initial_grade": rec.get("initial_grade"),
            "term_grade_status": rec.get("term_grade_status"),
            "loaded_at": loaded_at,
        })

    subject_rows = []
    for rec in subject_records:
        terms_by_num = {t["term"]: t.get("initial_grade") for t in rec.get("terms", [])}
        grades = [g for g in terms_by_num.values() if g is not None]
        avg_grade = round(sum(grades) / len(grades), 2) if grades else None
        subject_rows.append({
            "dataset_name": dataset_name,
            "run_id": run_id,
            "student_id": rec["student_id"],
            "student_name": rec["student_name"],
            "grade_level": rec["grade_level"],
            "section_name": rec["section_name"],
            "subject_id": rec["subject_id"],
            "subject_name": rec["subject_name"],
            "term1_initial_grade": terms_by_num.get(1),
            "term2_initial_grade": terms_by_num.get(2),
            "term3_initial_grade": terms_by_num.get(3),
            "average_initial_grade": avg_grade,
            "final_grade_status": rec.get("final_grade_status"),
            "loaded_at": loaded_at,
        })

    term_csv_path = CSV_DIR / f"{dataset_name}_term_grade_results.csv"
    subject_csv_path = CSV_DIR / f"{dataset_name}_student_subject_results.csv"

    if term_rows:
        with term_csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(term_rows[0].keys()))
            writer.writeheader()
            writer.writerows(term_rows)

    if subject_rows:
        with subject_csv_path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(subject_rows[0].keys()))
            writer.writeheader()
            writer.writerows(subject_rows)

    # 2. Load into SQLite database via SQLAlchemy
    if reset_db and DB_PATH.exists():
        DB_PATH.unlink()

    engine = create_engine(f"sqlite:///{DB_PATH.as_posix()}")
    metadata = MetaData()
    term_table, subject_table = get_warehouse_tables(metadata)
    metadata.create_all(engine)

    with engine.begin() as conn:
        if term_rows:
            conn.execute(term_table.insert(), term_rows)
        if subject_rows:
            conn.execute(subject_table.insert(), subject_rows)

    with engine.connect() as conn:
        total_term_in_db = len(conn.execute(select(term_table)).fetchall())
        total_subject_in_db = len(conn.execute(select(subject_table)).fetchall())

    engine.dispose()

    print(f"[LOAD SUCCESS] Dataset '{dataset_name}' (Run ID: {run_id}) loaded successfully.")
    print(f"  - CSV (Term Grades):     {term_csv_path} ({len(term_rows)} rows)")
    print(f"  - CSV (Student Summary): {subject_csv_path} ({len(subject_rows)} rows)")
    print(f"  - SQLite Warehouse DB:   {DB_PATH}")
    print(f"    * term_grade_results total rows in DB:      {total_term_in_db}")
    print(f"    * student_subject_results total rows in DB: {total_subject_in_db}")

    return {
        "dataset_name": dataset_name,
        "run_id": run_id,
        "term_csv": str(term_csv_path),
        "subject_csv": str(subject_csv_path),
        "db_path": str(DB_PATH),
        "term_rows_loaded": len(term_rows),
        "subject_rows_loaded": len(subject_rows),
        "total_term_in_db": total_term_in_db,
        "total_subject_in_db": total_subject_in_db,
        "term_rows": term_rows,
        "subject_rows": subject_rows,
    }
