import html
import json
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parent
DEMO_RESULTS_DIR = PIPELINE_DIR / "demo_results"
VIEWS_DIR = DEMO_RESULTS_DIR / "views"
RESULTS_JSON = DEMO_RESULTS_DIR / "etl_demo_results.json"

BASE_CSS = """
* { box-sizing: border-box; margin: 0; padding: 0; }
body {
  font-family: 'Segoe UI', -apple-system, BlinkMacSystemFont, sans-serif;
  background: #0f172a;
  color: #e2e8f0;
  padding: 28px 32px;
  line-height: 1.45;
}
.container { max-width: 1280px; margin: 0 auto; }
.header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  border-bottom: 1px solid #334155;
  padding-bottom: 16px;
  margin-bottom: 22px;
}
.title { font-size: 24px; font-weight: 700; color: #f8fafc; }
.subtitle { font-size: 13px; color: #94a3b8; margin-top: 4px; }
.badge {
  padding: 6px 14px;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 700;
  letter-spacing: 0.05em;
  text-transform: uppercase;
}
.badge-success { background: #064e3b; color: #6ee7b7; border: 1px solid #10b981; }
.badge-failed { background: #7f1d1d; color: #fca5a5; border: 1px solid #ef4444; }
.badge-info { background: #1e3a8a; color: #93c5fd; border: 1px solid #3b82f6; }
.grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; margin-bottom: 18px; }
.card {
  background: #1e293b;
  border: 1px solid #334155;
  border-radius: 10px;
  padding: 16px 18px;
  margin-bottom: 18px;
}
.card h2 {
  font-size: 15px;
  font-weight: 600;
  color: #f1f5f9;
  margin-bottom: 10px;
  display: flex;
  align-items: center;
  gap: 8px;
}
.kpi-row { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 18px; }
.kpi {
  background: #1e293b;
  border: 1px solid #334155;
  border-radius: 8px;
  padding: 12px 14px;
}
.kpi-label { font-size: 11px; text-transform: uppercase; color: #94a3b8; letter-spacing: 0.04em; }
.kpi-val { font-size: 18px; font-weight: 700; color: #f8fafc; margin-top: 4px; }
.kpi-val.ok { color: #34d399; }
.kpi-val.err { color: #f87171; }
table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
th, td { padding: 8px 10px; text-align: left; border-bottom: 1px solid #334155; }
th { background: #0f172a; color: #94a3b8; font-weight: 600; font-size: 11.5px; text-transform: uppercase; }
tr:hover td { background: #263348; }
pre.term {
  background: #020617;
  border: 1px solid #1e293b;
  border-radius: 8px;
  padding: 12px 14px;
  font-family: 'Cascadia Code', 'Consolas', monospace;
  font-size: 11.5px;
  color: #cbd5e1;
  white-space: pre-wrap;
  word-break: break-word;
  overflow-x: auto;
}
.err-line { color: #f87171; font-weight: 600; }
.ok-line { color: #34d399; font-weight: 600; }
.pill-err { display: inline-block; background: #450a0a; color: #fca5a5; border: 1px solid #dc2626; padding: 2px 7px; border-radius: 4px; font-size: 11px; font-family: monospace; }
.pill-ok { display: inline-block; background: #052e16; color: #86efac; border: 1px solid #16a34a; padding: 2px 7px; border-radius: 4px; font-size: 11px; font-family: monospace; }
.meta-note { font-size: 12px; color: #94a3b8; margin-top: 6px; }
"""


def esc(val):
    return html.escape(str(val))


def render_page(filename: str, title: str, subtitle: str, badge_text: str, badge_cls: str, body_html: str):
    doc = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>{esc(title)}</title>
<style>{BASE_CSS}</style>
</head>
<body>
<div class="container">
  <div class="header">
    <div>
      <div class="title">{esc(title)}</div>
      <div class="subtitle">{esc(subtitle)}</div>
    </div>
    <div class="badge {badge_cls}">{esc(badge_text)}</div>
  </div>
  {body_html}
</div>
</body>
</html>"""
    (VIEWS_DIR / filename).write_text(doc, encoding="utf-8")


def build_datasets_overview(data: dict):
    ds = data["dataset_summary"]
    rows = ""
    meta = [
        ("dataset1_grade4_valid", "Dataset 1 — Valid", "Grade 4 - Sampaguita (Math 4, Science 4)", "Clean valid records across Terms 1–3", "pill-ok"),
        ("dataset1_grade4_failed", "Dataset 1 — Failed", "Grade 4 - Sampaguita (Math 4, Science 4)", "Missing name (C-01), Duplicate _id (C-02), Broken sectionId (C-05), Score > totalItems & negative score (C-04), Owner mismatch (TR-005)", "pill-err"),
        ("dataset2_grade6_valid", "Dataset 2 — Valid", "Grade 6 - Rizal (English 6, Filipino 6)", "Valid records + whitespace in student name trimmed by Rule S-01", "pill-ok"),
        ("dataset2_grade6_failed", "Dataset 2 — Failed", "Grade 6 - Rizal (English 6, Filipino 6)", "Missing totalItems (C-01), String grade 'Six' (C-03), Score 120 > 50 (C-04), Duplicate score (TR-006), Unknown subjectId (TR-002), Invalid term=99 & pct=145.5%", "pill-err"),
    ]
    for key, label, desc, notes, pill in meta:
        c = ds[key]
        rows += f"""
        <tr>
          <td><span class="{pill}">{esc(label)}</span><div class="meta-note">{esc(key)}</div></td>
          <td>{esc(desc)}</td>
          <td>{c['sections']}</td>
          <td>{c['subjects']}</td>
          <td>{c['students']}</td>
          <td>{c['assessments']}</td>
          <td>{c['assessmentScores']}</td>
          <td>{esc(notes)}</td>
        </tr>"""

    body = f"""
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-label">ETL System</div><div class="kpi-val">EduLITE Analytics</div></div>
      <div class="kpi"><div class="kpi-label">Prepared Datasets</div><div class="kpi-val ok">2 Datasets (4 Scenarios)</div></div>
      <div class="kpi"><div class="kpi-label">Collections / Dataset</div><div class="kpi-val">5 MongoDB JSON</div></div>
      <div class="kpi"><div class="kpi-label">Storage Targets</div><div class="kpi-val">CSV + SQLite (SQLAlchemy)</div></div>
    </div>
    <div class="card">
      <h2>Prepared Datasets Inventory (Stored in pipeline/demo_datasets/)</h2>
      <table>
        <thead>
          <tr>
            <th>Dataset Variant</th>
            <th>Grade / Section / Subjects</th>
            <th>Sections</th>
            <th>Subjects</th>
            <th>Students</th>
            <th>Assessments</th>
            <th>Scores</th>
            <th>Test Purpose / Injected Conditions</th>
          </tr>
        </thead>
        <tbody>{rows}</tbody>
      </table>
    </div>
    <div class="grid-2">
      <div class="card">
        <h2>Pipeline Architecture Executed</h2>
        <pre class="term">1. Extraction Validation   (extraction.validate_records)
2. Handover Verification   (transformation_input.py)
3. Data Quality Profiling  (data_profiling.py -> CSV)
4. Data Cleaning Rules     (data_cleaning.py: S-01, C-01..C-05)
5. Grade Transformation    (transformation.py: Prefect Flow)
6. Output Validation       (transformation_validation.py: Prefect Flow)
7. Acceptance &amp; Handover   (transformation_acceptance.py: Prefect Flow)
8. Load to Data Storage    (load_storage.py -> CSV + SQLite DB)</pre>
      </div>
      <div class="card">
        <h2>EduLITE Grading Formula Applied in Transformation</h2>
        <pre class="term">Written Work (WW):      20% weight
Performance Task (PT):  50% weight
Summative Test (ST):    30% weight
  └── ST1 (30%) + ST2 (30%) + Term Exam (40%)

Initial Grade = (WW% × 0.20) + (PT% × 0.50) + (ST% × 0.30)
Terms Evaluated: Term 1, Term 2, Term 3 per Student × Subject</pre>
      </div>
    </div>
    """
    render_page(
        "01_datasets_overview.html",
        "EduLITE ETL Demonstration — Prepared Datasets Overview",
        "Navotas Elementary School Assessment Analytics Pipeline | 2 Datasets × (Success + Failure)",
        "2 DATASETS READY",
        "badge-info",
        body,
    )


def build_success_page(filename: str, sc: dict, title: str):
    load_sum = sc["load_summary"]
    subj_rows = ""
    for r in load_sum["subject_rows"]:
        subj_rows += f"""
        <tr>
          <td>{esc(r['student_name'])}</td>
          <td>Grade {esc(r['grade_level'])} - {esc(r['section_name'])}</td>
          <td>{esc(r['subject_name'])}</td>
          <td>{esc(r['term1_initial_grade'])}</td>
          <td>{esc(r['term2_initial_grade'])}</td>
          <td>{esc(r['term3_initial_grade'])}</td>
          <td><strong>{esc(r['average_initial_grade'])}</strong></td>
          <td><span class="pill-ok">{esc(r['final_grade_status'])}</span></td>
        </tr>"""

    term_sample_rows = ""
    for r in load_sum["term_rows"][:6]:
        term_sample_rows += f"""
        <tr>
          <td>{esc(r['student_name'])}</td>
          <td>{esc(r['subject_name'])}</td>
          <td>Term {esc(r['term'])}</td>
          <td>{esc(r['written_work_pct'])}%</td>
          <td>{esc(r['performance_task_pct'])}%</td>
          <td>{esc(r['summative_test_pct'])}%</td>
          <td><strong>{esc(r['initial_grade'])}</strong></td>
          <td><span class="pill-ok">{esc(r['status'])}</span></td>
        </tr>"""

    log_lines = []
    for step_key, step_val in sc["steps"].items():
        out = step_val["output"].strip()
        if not out:
            continue
        log_lines.append(f"--- [{step_key.upper()}] ---")
        if len(out) > 650:
            out = out[:650] + "\n... (truncated for display)"
        log_lines.append(out)
    terminal_log = "\n".join(log_lines)

    body = f"""
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-label">Extraction Run ID</div><div class="kpi-val">{esc(sc['extraction_run_id'])}</div></div>
      <div class="kpi"><div class="kpi-label">Acceptance Decision</div><div class="kpi-val ok">{esc(sc['acceptance_decision'])}</div></div>
      <div class="kpi"><div class="kpi-label">Pipeline Action</div><div class="kpi-val ok">{esc(sc['pipeline_action'])}</div></div>
      <div class="kpi"><div class="kpi-label">Term Grades Loaded</div><div class="kpi-val ok">{load_sum['term_rows_loaded']} rows</div></div>
    </div>
    <div class="card">
      <h2>Transformed Student Subject Summary (Successfully Processed)</h2>
      <table>
        <thead>
          <tr>
            <th>Student Name</th><th>Class</th><th>Subject</th>
            <th>Term 1</th><th>Term 2</th><th>Term 3</th><th>Avg Initial Grade</th><th>Status</th>
          </tr>
        </thead>
        <tbody>{subj_rows}</tbody>
      </table>
    </div>
    <div class="card">
      <h2>Sample Term-Level Component Breakdown (Written Work 20% | Perf Task 50% | Summative 30%)</h2>
      <table>
        <thead>
          <tr>
            <th>Student</th><th>Subject</th><th>Term</th>
            <th>WW %</th><th>PT %</th><th>Summative %</th><th>Initial Grade</th><th>Status</th>
          </tr>
        </thead>
        <tbody>{term_sample_rows}</tbody>
      </table>
    </div>
    <div class="card">
      <h2>Captured ETL Pipeline Execution Output</h2>
      <pre class="term">{esc(terminal_log)}</pre>
    </div>
    """
    render_page(
        filename,
        title,
        f"Dataset: {sc['dataset_name']} | Transformation Run: {sc['transformation_run_id']}",
        "ETL SUCCESS · APPROVED",
        "badge-success",
        body,
    )


def build_failure_page(filename: str, sc: dict, title: str):
    # Pick up to 5 diverse rejection rows (prioritizing unique rule/table combos)
    seen_rules = set()
    selected_rej = []
    for r in sc["rejected_records"]:
        key = (r["table"], "; ".join(r["reasons"]))
        if key not in seen_rules:
            seen_rules.add(key)
            selected_rej.append(r)
        if len(selected_rej) >= 6:
            break

    rej_rows = ""
    for r in selected_rej:
        rej_rows += f"""
        <tr>
          <td>{esc(r['table'])}</td>
          <td><code>{esc(r['record_id'])}</code></td>
          <td><span class="pill-err">{esc('; '.join(r['reasons']))}</span></td>
        </tr>"""

    quar_rows = ""
    for r in sc["quarantine_records"][:5]:
        quar_rows += f"""
        <tr>
          <td><span class="pill-err">{esc(r['rule_id'])}</span></td>
          <td>{esc(r['rejection_reason'])}</td>
          <td><code>{esc(json.dumps(r['record_reference']))}</code></td>
        </tr>"""

    crit_html = "".join(f"<li>{esc(c)}</li>" for c in sc["critical_failures"])

    log_lines = []
    for step_key, step_val in sc["steps"].items():
        out = step_val["output"].strip()
        if not out:
            continue
        log_lines.append(f"--- [{step_key.upper()}] ---")
        if len(out) > 480:
            out = out[:480] + "\n... (truncated)"
        log_lines.append(out)
    terminal_log = "\n".join(log_lines)

    body = f"""
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-label">Extraction Status</div><div class="kpi-val err">FAILED</div></div>
      <div class="kpi"><div class="kpi-label">Acceptance Decision</div><div class="kpi-val err">{esc(sc['acceptance_decision'])}</div></div>
      <div class="kpi"><div class="kpi-label">Pipeline Action</div><div class="kpi-val err">{esc(sc['pipeline_action'])}</div></div>
      <div class="kpi"><div class="kpi-label">Rejected / Quarantined</div><div class="kpi-val err">{len(sc['rejected_records'])} clean / {len(sc['quarantine_records'])} trn</div></div>
    </div>
    <div class="grid-2">
      <div class="card">
        <h2>Data Cleaning Rejections — Distinct Error Rules ({len(sc['rejected_records'])} total)</h2>
        <table>
          <thead><tr><th>Collection</th><th>Record ID</th><th>Error Rule &amp; Reason</th></tr></thead>
          <tbody>{rej_rows}</tbody>
        </table>
      </div>
      <div class="card">
        <h2>Transformation Quarantine &amp; Critical Acceptance Failures</h2>
        <ul style="margin: 0 0 10px 18px; color: #fca5a5; font-size: 12.5px;">{crit_html}</ul>
        <table>
          <thead><tr><th>Rule</th><th>Quarantine Reason</th><th>Reference</th></tr></thead>
          <tbody>{quar_rows}</tbody>
        </table>
      </div>
    </div>
    <div class="card">
      <h2>Captured Failed ETL Execution Output &amp; Blocked Load Evidence</h2>
      <pre class="term">{esc(terminal_log)}</pre>
    </div>
    """
    render_page(
        filename,
        title,
        f"Dataset: {sc['dataset_name']} | Run: {sc['extraction_run_id']} -> {sc['transformation_run_id']}",
        "ETL FAILED · REJECTED",
        "badge-failed",
        body,
    )


def build_storage_page(data: dict):
    st = data["storage"]
    csv_cards = ""
    for f in st["csv_files"]:
        preview_lines = "\n".join(f["preview"].splitlines()[:5])
        csv_cards += f"""
        <div class="card">
          <h2>CSV Output: {esc(f['name'])} ({f['size_bytes']} bytes)</h2>
          <pre class="term" style="font-size:10.5px;">{esc(preview_lines)}</pre>
        </div>"""

    db_rows = ""
    for r in st["db_subject_rows"]:
        db_rows += f"""
        <tr>
          <td>{esc(r['dataset_name'])}</td>
          <td>{esc(r['student_name'])}</td>
          <td>Grade {esc(r['grade_level'])} - {esc(r['section_name'])}</td>
          <td>{esc(r['subject_name'])}</td>
          <td>{esc(r['term1_initial_grade'])}</td>
          <td>{esc(r['term2_initial_grade'])}</td>
          <td>{esc(r['term3_initial_grade'])}</td>
          <td><strong>{esc(r['average_initial_grade'])}</strong></td>
        </tr>"""

    body = f"""
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-label">SQLite Warehouse DB</div><div class="kpi-val ok">edulite_warehouse.db</div></div>
      <div class="kpi"><div class="kpi-label">DB File Size</div><div class="kpi-val">{st['db_size_bytes']:,} bytes</div></div>
      <div class="kpi"><div class="kpi-label">term_grade_results Rows</div><div class="kpi-val ok">{st['db_term_count']} rows</div></div>
      <div class="kpi"><div class="kpi-label">student_subject_results</div><div class="kpi-val ok">{st['db_subject_count']} rows</div></div>
    </div>
    <div class="card">
      <h2>SQLAlchemy / SQLite Query: SELECT * FROM student_subject_results (Both Datasets Stored)</h2>
      <table>
        <thead>
          <tr>
            <th>Dataset</th><th>Student</th><th>Class</th><th>Subject</th>
            <th>Term 1</th><th>Term 2</th><th>Term 3</th><th>Average</th>
          </tr>
        </thead>
        <tbody>{db_rows}</tbody>
      </table>
    </div>
    <div class="grid-2">{csv_cards}</div>
    """
    render_page(
        "06_data_storage_outputs.html",
        "Data Storage Outputs — CSV Files & SQLite Warehouse (SQLAlchemy)",
        f"Storage Path: {st['db_path']} & pipeline/data/storage/csv/",
        "STORAGE VERIFIED",
        "badge-success",
        body,
    )


def main():
    VIEWS_DIR.mkdir(parents=True, exist_ok=True)
    data = json.loads(RESULTS_JSON.read_text(encoding="utf-8"))
    build_datasets_overview(data)
    build_success_page("02_dataset1_success_etl.html", data["ds1_success"], "Dataset 1 (Grade 4 - Sampaguita) — Successful ETL")
    build_failure_page("03_dataset1_failed_etl.html", data["ds1_failed"], "Dataset 1 (Grade 4 - Sampaguita) — Failed ETL & Errors")
    build_success_page("04_dataset2_success_etl.html", data["ds2_success"], "Dataset 2 (Grade 6 - Rizal) — Successful ETL")
    build_failure_page("05_dataset2_failed_etl.html", data["ds2_failed"], "Dataset 2 (Grade 6 - Rizal) — Failed ETL & Errors")
    build_storage_page(data)
    print(f"Generated 6 HTML result views in: {VIEWS_DIR}")


if __name__ == "__main__":
    main()
