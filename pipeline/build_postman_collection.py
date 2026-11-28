import json
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parent
COLLECTION_PATH = PIPELINE_DIR / "EduLITE_ETL_Postman_Collection.json"


def make_compact_dataset(
    dataset_name: str,
    owner_id: str,
    grade: int,
    section_id: str,
    section_name: str,
    subject_id: str,
    subject_name: str,
    student_id: str,
    student_name: str,
    scores_by_term: dict[int, list[int]],
):
    """Build a compact, super-readable 1-student / 1-subject / 3-term EduLITE JSON dataset for Postman Body."""
    templates = [
        ("ww", "Written Work", "written_work", None, 20),
        ("pt", "Performance Task", "performance_task", None, 50),
        ("st1", "Summative Test 1", "summative_test", 1, 30),
        ("st2", "Summative Test 2", "summative_test", 2, 30),
        ("te", "Term Exam", "term_exam", 1, 50),
    ]
    assessments = []
    scores = []
    for term in (1, 2, 3):
        t_scores = scores_by_term[term]
        for idx, (code, label, cat, seq, total) in enumerate(templates):
            aid = f"{subject_id}-t{term}-{code}"
            a_doc = {
                "_id": aid,
                "name": f"{subject_name} T{term} {label}",
                "subjectId": subject_id,
                "totalItems": total,
                "category": cat,
                "term": term,
                "classSections": [{"grade": grade, "sectionId": section_id}],
                "date": f"2026-0{7 + term}-15",
                "ownerId": owner_id,
            }
            if seq is not None:
                a_doc["sequence"] = seq
            assessments.append(a_doc)
            scores.append({
                "_id": f"sc-{student_id}-t{term}-{code}",
                "studentId": student_id,
                "assessmentId": aid,
                "score": t_scores[idx],
                "ownerId": owner_id,
            })

    return {
        "dataset_name": dataset_name,
        "sections": [{"_id": section_id, "name": section_name}],
        "subjects": [{"_id": subject_id, "name": subject_name, "ownerId": owner_id}],
        "students": [
            {
                "_id": student_id,
                "name": student_name,
                "grade": grade,
                "sectionId": section_id,
                "subjectIds": [subject_id],
                "ownerId": owner_id,
            }
        ],
        "assessments": assessments,
        "assessmentScores": scores,
    }


def build_collection():
    ds1_ok = make_compact_dataset(
        dataset_name="dataset1_grade4_math_valid",
        owner_id="teacher-01",
        grade=4,
        section_id="sec-4-sampaguita",
        section_name="Sampaguita",
        subject_id="sub-math4",
        subject_name="Mathematics 4",
        student_id="stu-juan",
        student_name="Juan Dela Cruz",
        scores_by_term={
            1: [18, 44, 26, 27, 45],
            2: [19, 46, 27, 28, 46],
            3: [20, 48, 28, 29, 48],
        },
    )

    # Dataset 1 Failed: Missing student name (null), negative score (-5), owner mismatch
    ds1_fail = json.loads(json.dumps(ds1_ok))
    ds1_fail["dataset_name"] = "dataset1_grade4_math_failed"
    ds1_fail["students"][0]["name"] = None
    ds1_fail["assessmentScores"][0]["score"] = -5

    ds2_ok = make_compact_dataset(
        dataset_name="dataset2_grade6_english_valid",
        owner_id="teacher-02",
        grade=6,
        section_id="sec-6-rizal",
        section_name="Rizal",
        subject_id="sub-eng6",
        subject_name="English 6",
        student_id="stu-sofia",
        student_name="  Sofia Mendoza  ",  # Demonstrates Rule S-01 whitespace trimming!
        scores_by_term={
            1: [19, 47, 28, 28, 47],
            2: [19, 48, 29, 28, 48],
            3: [20, 49, 29, 29, 49],
        },
    )

    # Dataset 2 Failed: Invalid string grade ("Six"), missing totalItems (null), unknown subjectId
    ds2_fail = json.loads(json.dumps(ds2_ok))
    ds2_fail["dataset_name"] = "dataset2_grade6_english_failed"
    ds2_fail["students"][0]["grade"] = "Six"
    ds2_fail["assessments"][0]["totalItems"] = None
    ds2_fail["students"][0]["subjectIds"] = ["sub-unknown-999"]

    collection = {
        "info": {
            "name": "EduLITE Interactive Postman ETL (100% Local-Safe)",
            "description": (
                "Send any JSON dataset directly in Postman Body to POST /etl/run and see instant "
                "SUCCESS / FAILED status, stage breakdown, errors, and local CSV + SQLite storage. "
                "Zero writes to MongoDB Atlas."
            ),
            "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json",
        },
        "variable": [{"key": "baseUrl", "value": "http://127.0.0.1:8000", "type": "string"}],
        "item": [
            {
                "name": "1. Reset Local Warehouse (Clean Slate)",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
                            "pm.test('Local storage cleared', () => pm.expect(pm.response.json().status).to.eql('OK'));",
                        ],
                    },
                }],
                "request": {
                    "method": "DELETE",
                    "header": [],
                    "url": {"raw": "{{baseUrl}}/storage/reset", "host": ["{{baseUrl}}"], "path": ["storage", "reset"]},
                },
            },
            {
                "name": "2. Dataset 1 (Grade 4) — SUCCESSFUL ETL (Editable JSON Body)",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
                            "pm.test('ETL Status is SUCCESS & Atlas untouched', () => {",
                            "    const res = pm.response.json();",
                            "    pm.expect(res.status).to.eql('SUCCESS');",
                            "    pm.expect(res.mongodb_atlas_modified).to.eql(false);",
                            "    pm.expect(res.stage_status['7_acceptance']).to.include('APPROVED');",
                            "});",
                        ],
                    },
                }],
                "request": {
                    "method": "POST",
                    "header": [{"key": "Content-Type", "value": "application/json"}],
                    "body": {"mode": "raw", "raw": json.dumps(ds1_ok, indent=2)},
                    "url": {"raw": "{{baseUrl}}/etl/run", "host": ["{{baseUrl}}"], "path": ["etl", "run"]},
                },
            },
            {
                "name": "3. Dataset 1 (Grade 4) — FAILED ETL (Editable JSON Body)",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 422 Unprocessable Entity', () => pm.response.to.have.status(422));",
                            "pm.test('ETL Status is FAILED & Load BLOCKED', () => {",
                            "    const res = pm.response.json();",
                            "    pm.expect(res.status).to.eql('FAILED');",
                            "    pm.expect(res.stage_status['8_load_storage']).to.eql('BLOCKED');",
                            "    pm.expect(res.errors.length).to.be.above(0);",
                            "});",
                        ],
                    },
                }],
                "request": {
                    "method": "POST",
                    "header": [{"key": "Content-Type", "value": "application/json"}],
                    "body": {"mode": "raw", "raw": json.dumps(ds1_fail, indent=2)},
                    "url": {"raw": "{{baseUrl}}/etl/run", "host": ["{{baseUrl}}"], "path": ["etl", "run"]},
                },
            },
            {
                "name": "4. Dataset 2 (Grade 6) — SUCCESSFUL ETL (Editable JSON Body)",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
                            "pm.test('ETL Status is SUCCESS (S-01 whitespace cleaned)', () => {",
                            "    const res = pm.response.json();",
                            "    pm.expect(res.status).to.eql('SUCCESS');",
                            "    pm.expect(res.transformed_results.student_subject_summary[0].student_name).to.eql('Sofia Mendoza');",
                            "});",
                        ],
                    },
                }],
                "request": {
                    "method": "POST",
                    "header": [{"key": "Content-Type", "value": "application/json"}],
                    "body": {"mode": "raw", "raw": json.dumps(ds2_ok, indent=2)},
                    "url": {"raw": "{{baseUrl}}/etl/run", "host": ["{{baseUrl}}"], "path": ["etl", "run"]},
                },
            },
            {
                "name": "5. Dataset 2 (Grade 6) — FAILED ETL (Editable JSON Body)",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 422 Unprocessable Entity', () => pm.response.to.have.status(422));",
                            "pm.test('ETL Status is FAILED & Load BLOCKED', () => {",
                            "    const res = pm.response.json();",
                            "    pm.expect(res.status).to.eql('FAILED');",
                            "    pm.expect(res.stage_status['8_load_storage']).to.eql('BLOCKED');",
                            "    pm.expect(res.errors.length).to.be.above(0);",
                            "});",
                        ],
                    },
                }],
                "request": {
                    "method": "POST",
                    "header": [{"key": "Content-Type", "value": "application/json"}],
                    "body": {"mode": "raw", "raw": json.dumps(ds2_fail, indent=2)},
                    "url": {"raw": "{{baseUrl}}/etl/run", "host": ["{{baseUrl}}"], "path": ["etl", "run"]},
                },
            },
            {
                "name": "6. Inspect Local Storage (CSV Files & SQLite Warehouse)",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
                            "pm.test('Only approved datasets are stored locally', () => {",
                            "    const res = pm.response.json();",
                            "    pm.expect(res.sqlite_warehouse.term_grade_results_count).to.eql(6);",
                            "    pm.expect(res.sqlite_warehouse.student_subject_results_count).to.eql(2);",
                            "});",
                        ],
                    },
                }],
                "request": {
                    "method": "GET",
                    "header": [],
                    "url": {"raw": "{{baseUrl}}/storage/summary", "host": ["{{baseUrl}}"], "path": ["storage", "summary"]},
                },
            },
            {
                "name": "7. Bonus (Read-Only): Inspect Live MongoDB Atlas Databases",
                "event": [{
                    "listen": "test",
                    "script": {
                        "type": "text/javascript",
                        "exec": [
                            "pm.test('HTTP 200 OK', () => pm.response.to.have.status(200));",
                            "pm.test('Atlas is READ_ONLY and reachable', () => {",
                            "    const res = pm.response.json();",
                            "    pm.expect(res.atlas_ping).to.eql(true);",
                            "    pm.expect(res.access_mode).to.eql('READ_ONLY');",
                            "});",
                        ],
                    },
                }],
                "request": {
                    "method": "GET",
                    "header": [],
                    "url": {"raw": "{{baseUrl}}/mongo/databases", "host": ["{{baseUrl}}"], "path": ["mongo", "databases"]},
                },
            },
        ],
    }

    COLLECTION_PATH.write_text(json.dumps(collection, indent=2), encoding="utf-8")
    print(f"Generated interactive Postman collection: {COLLECTION_PATH}")


if __name__ == "__main__":
    build_collection()
