"""EduLITE Elementary Assessment Analytics (Grades 1-6) — Streamlit SQLite dashboard.

Run from the pipeline directory:
    uv run --no-sync streamlit run src/dashboard/app.py

The app never writes to the ETL database. It only displays approved/current
Elementary (Grades 1-6) fact_term_grades already committed by Stage 3 Loading.
"""
from __future__ import annotations

import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import plotly.express as px
import streamlit as st

DASHBOARD_DIR = Path(__file__).resolve().parent
if str(DASHBOARD_DIR) not in sys.path:
    sys.path.insert(0, str(DASHBOARD_DIR))

from analytics import (  # noqa: E402
    ELEMENTARY_GRADES,
    classify_student_subjects,
    count_excluded_non_elementary,
    prepare_grade_data,
    summary_metrics,
)

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB = ROOT / "data" / "warehouse" / "edulite_analytics.sqlite"
NEEDED_TABLES = {"fact_term_grades", "load_batches"}
PALETTE = {
    "At risk": "#c44854",
    "On track": "#3975ad",
    "Needs enrichment": "#228c77",
    "Insufficient data": "#9ba2ae",
    "COMPLETE": "#228c77",
    "INCOMPLETE / PENDING": "#dc9a43",
}

st.set_page_config(page_title="EduLITE | Assessment Analytics", page_icon="📚", layout="wide")
st.markdown("""
<style>
.block-container {padding-top:1.5rem; max-width:1450px}
[data-testid="stMetric"] {border:1px solid #dadee5; padding:1rem; border-radius:12px}
[data-testid="stMetricLabel"] {font-weight:600}
.edulite-eyebrow {color:#3975ad; font-weight:700; font-size:.9rem; letter-spacing:.07em}
.edulite-subtitle {color:#697789; margin-top:-.5rem; margin-bottom:1rem}
</style>
""", unsafe_allow_html=True)


def path_from_input(raw: str) -> Path:
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = ROOT / path
    return path.resolve()


@st.cache_data(show_spinner=False)
def read_warehouse(path_string: str, file_mtime_ns: int, file_size: int):
    """Read only; cache invalidation uses database file timestamp/size."""
    _ = (file_mtime_ns, file_size)
    db_path = Path(path_string)
    # SQLite URI 'mode=ro' prevents accidental database creation/modification.
    uri = f"file:{quote(db_path.as_posix(), safe='/:')}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as conn:
        conn.execute("PRAGMA query_only=ON")
        present = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not NEEDED_TABLES.issubset(present):
            raise ValueError("Expected Loading tables are missing: " + ", ".join(sorted(NEEDED_TABLES - present)))
        facts = pd.read_sql_query("SELECT * FROM fact_term_grades WHERE is_current=1", conn)
        loads = pd.read_sql_query("""
            SELECT batch_id, end_time, records_received, records_inserted, records_updated
            FROM load_batches WHERE status='SUCCESS' ORDER BY end_time DESC LIMIT 1
        """, conn)
    return facts, loads


def show_chart(fig, *, key=None):
    fig.update_layout(margin=dict(l=12, r=12, t=24, b=12),
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                      font=dict(size=12), legend_title_text="")
    st.plotly_chart(fig, use_container_width=True, key=key)


def formatted_grade(value):
    return "—" if value is None or pd.isna(value) else f"{value:.2f}"


st.markdown('<div class="edulite-eyebrow">EDULITE · ELEMENTARY ASSESSMENT ANALYTICS (GRADES 1–6)</div>', unsafe_allow_html=True)
st.title("Academic Performance Dashboard (Grades 1–6)")
st.markdown('<div class="edulite-subtitle">Elementary student performance · Subject analysis · At-risk and enrichment screening</div>', unsafe_allow_html=True)

st.sidebar.header("Dashboard settings")
chosen_db = st.sidebar.text_input("SQLite warehouse", value=os.environ.get("EDULITE_DB_PATH", str(DEFAULT_DB)),
                                  help="Existing SQLite file created by Stage 3 Loading")
db = path_from_input(chosen_db)
if st.sidebar.button("Refresh data"):
    read_warehouse.clear()
    st.rerun()

if not db.is_file():
    st.warning("No SQLite reporting database found at the selected path. Run an approved Loading batch first, or choose your existing test database in the sidebar.")
    st.code(str(db))
    st.stop()

try:
    stat = db.stat()
    raw, latest_load = read_warehouse(str(db), stat.st_mtime_ns, stat.st_size)
except (sqlite3.Error, ValueError, OSError) as exc:
    st.error(f"The reporting database could not be read: {exc}")
    st.stop()

if raw.empty:
    st.info("The SQLite warehouse contains no current term-grade records. Complete an approved Loading batch first.")
    st.stop()

basis_choice = st.sidebar.radio("Grade used for reporting", ["Initial Grade", "Official Term Grade"],
                                help="Initial Grade is a computed 0–100 result. Official Term Grade requires completed transmutation.")
basis = "initial" if basis_choice == "Initial Grade" else "official"
try:
    excluded_non_elementary = count_excluded_non_elementary(raw)
    data = prepare_grade_data(raw, basis, elementary_only=True)
except ValueError as exc:
    st.error(f"The warehouse schema does not match EduLITE: {exc}")
    st.stop()

if excluded_non_elementary:
    st.info(
        f"Excluded {excluded_non_elementary:,} non-elementary record(s) outside Grades 1–6 "
        "from this Elementary dashboard view."
    )

if data.empty:
    st.warning("No Elementary (Grades 1–6) records found in the selected SQLite warehouse. Re-run the ETL with Grades 1–6 student data.")
    st.stop()

st.sidebar.subheader("Filters (Grades 1–6)")
grade_levels = [int(g) for g in sorted(data["grade_level"].dropna().unique().tolist()) if int(g) in ELEMENTARY_GRADES]
selected_levels = st.sidebar.multiselect(
    "Grade level (Grades 1–6)",
    grade_levels,
    default=grade_levels,
    format_func=lambda g: f"Grade {int(g)}",
)
section_labels = dict(zip(data["section_id"].astype(str), data["section_display"].astype(str)))
sections = sorted(data["section_id"].dropna().astype(str).unique().tolist(), key=lambda k: section_labels[k])
selected_sections = st.sidebar.multiselect("Section", sections, default=sections,
                                          format_func=lambda item: f"{section_labels.get(item, item)} ({item})")
subject_labels = dict(zip(data["subject_id"].astype(str), data["subject_display"].astype(str)))
subjects = sorted(data["subject_id"].dropna().astype(str).unique().tolist(), key=lambda k: subject_labels[k])
selected_subjects = st.sidebar.multiselect("Subject", subjects, default=subjects,
                                          format_func=lambda item: subject_labels.get(item, item))
terms = sorted(int(x) for x in data["term"].dropna().unique())
selected_terms = st.sidebar.multiselect("Academic term", terms, default=terms)

st.sidebar.subheader("Screening rules")
risk_below = st.sidebar.number_input("At risk: average below", min_value=0.0, max_value=100.0,
                                     value=75.0, step=1.0)
enrichment_at = st.sidebar.number_input("Needs enrichment: average at least", min_value=0.0,
                                       max_value=100.0, value=90.0, step=1.0)
if risk_below >= enrichment_at:
    st.error("The at-risk cutoff must be lower than the enrichment cutoff.")
    st.stop()

selected = data[
    data["grade_level"].isin(selected_levels)
    & data["section_id"].astype(str).isin(selected_sections)
    & data["subject_id"].astype(str).isin(selected_subjects)
    & data["term"].isin(selected_terms)
].copy()

if latest_load.empty:
    st.caption("No successful load metadata found. Showing current rows only.")
else:
    load = latest_load.iloc[0]
    st.caption(f"Last successful load: {load['end_time']}  |  Batch: {load['batch_id']}  |  Source: read-only SQLite")

if selected.empty:
    st.info("No records match the selected filters. Try selecting additional sections, subjects, or terms.")
    st.stop()

stats = summary_metrics(selected)
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Students", f"{stats['students']:,}")
col2.metric("Subjects", f"{stats['subjects']:,}")
col3.metric("Complete grades", f"{stats['complete_records']:,}")
col4.metric("Incomplete / pending", f"{stats['incomplete_records']:,}")
col5.metric(f"Average {basis_choice}", formatted_grade(stats["average_grade"]))

if basis == "official" and stats["incomplete_records"]:
    st.info("Official Term Grades that are awaiting transmutation are excluded from completed-grade averages and screening.")

screened = classify_student_subjects(selected, selected_terms, risk_below, enrichment_at)
student_tab, subject_tab, screening_tab = st.tabs([
    "🎓 Student Performance Dashboard", "📊 Subject Performance Analysis", "🧭 At Risk & Needs Enrichment"
])

with student_tab:
    st.subheader("Student Performance Dashboard")
    left, right = st.columns(2)
    complete = selected[selected["report_grade"].notna()]
    with left:
        st.markdown("**Completed grade distribution**")
        if complete.empty:
            st.info("No completed grades are available for this selection.")
        else:
            fig = px.histogram(complete, x="report_grade", nbins=16,
                               labels={"report_grade": basis_choice}, color_discrete_sequence=["#3975ad"])
            fig.update_xaxes(range=[0, 100])
            show_chart(fig, key="grade_histogram")
    with right:
        st.markdown("**Average by academic term**")
        if complete.empty:
            st.info("No completed grades are available for this selection.")
        else:
            by_term = complete.groupby("term", as_index=False)["report_grade"].mean()
            fig = px.line(by_term.sort_values("term"), x="term", y="report_grade", markers=True,
                          labels={"term":"Academic term", "report_grade": f"Average {basis_choice}"},
                          color_discrete_sequence=["#228c77"])
            fig.update_yaxes(range=[0, 100])
            fig.update_xaxes(dtick=1)
            show_chart(fig, key="grade_term_trend")

    st.markdown("**Average by Elementary Grade Level (Grades 1–6)**")
    if complete.empty:
        st.info("No completed grades are available for grade-level comparison.")
    else:
        by_grade = (
            complete.groupby("grade_level", as_index=False)
            .agg(average_grade=("report_grade", "mean"), completed=("report_grade", "count"))
            .sort_values("grade_level")
        )
        by_grade["grade_label"] = by_grade["grade_level"].map(lambda g: f"Grade {int(g)}")
        fig = px.bar(
            by_grade,
            x="grade_label",
            y="average_grade",
            hover_data=["completed"],
            labels={"grade_label": "Grade Level", "average_grade": f"Average {basis_choice}"},
            color_discrete_sequence=["#3975ad"],
        )
        fig.update_yaxes(range=[0, 100])
        show_chart(fig, key="grade_level_bar")

    st.markdown("**Individual student report**")
    people = (selected[["student_id", "student_display"]]
              .drop_duplicates().sort_values(["student_display", "student_id"]))
    person_labels = dict(zip(people["student_id"], people["student_display"]))
    chosen_student = st.selectbox("Select student", people["student_id"].tolist(),
                                  format_func=lambda sid: f"{person_labels.get(sid, sid)} ({sid})")
    individual = selected[selected["student_id"].eq(chosen_student)].copy()
    output_columns = ["subject_display", "term", "written_work_percentage",
                      "performance_task_percentage", "summative_test_percentage", "initial_grade",
                      "term_grade", "status", "term_grade_status", "report_status"]
    st.dataframe(individual[output_columns].sort_values(["subject_display", "term"]).rename(columns={
        "subject_display": "Subject", "term": "Term", "written_work_percentage": "Written Work %",
        "performance_task_percentage": "Performance Task %", "summative_test_percentage": "Summative %",
        "initial_grade": "Initial Grade", "term_grade": "Official Term Grade", "status": "Assessment status",
        "term_grade_status": "Official grade status", "report_status": "Selected grade status",
    }), hide_index=True, use_container_width=True)
    st.caption(
        "Grading rules: (1) Missing or blank assessment scores mark the term grade as INCOMPLETE / PENDING "
        "during Transformation rather than defaulting to 0. (2) Incomplete/pending term grades stay blank, "
        "require manual review before loading, and are screened as 'Insufficient data'. "
        "(3) Students missing a required grade level are rejected during Data Cleaning."
    )

with subject_tab:
    st.subheader("Subject Performance Analysis")
    left, right = st.columns(2)
    with left:
        st.markdown("**Average completed grade by subject**")
        by_subject = (selected.groupby(["subject_id", "subject_display"], as_index=False)
                      .agg(average_grade=("report_grade", "mean"),
                           completed=("report_grade", "count"),
                           total=("report_grade", "size")))
        graph = by_subject.dropna(subset=["average_grade"]).sort_values("average_grade", ascending=True)
        if graph.empty:
            st.info("No completed subject grades to compare.")
        else:
            fig = px.bar(graph, y="subject_display", x="average_grade", orientation="h",
                         hover_data=["completed", "total"], labels={"subject_display": "Subject", "average_grade": "Average grade"},
                         color_discrete_sequence=["#3975ad"])
            fig.update_xaxes(range=[0, 100])
            show_chart(fig, key="subject_bar")
    with right:
        st.markdown("**Completed versus incomplete term records**")
        completeness = (
            selected.groupby(["subject_id", "subject_display", "report_status"])
            .size()
            .reset_index(name="records")
        )
        fig = px.bar(completeness, x="subject_display", y="records", color="report_status", barmode="stack",
                     color_discrete_map=PALETTE,
                     labels={"subject_display":"Subject", "records":"Term records", "report_status":"Status"})
        show_chart(fig, key="subject_completeness")

    st.markdown("**Subject performance by term**")
    pivot = selected.pivot_table(index=["subject_id", "subject_display"], columns="term", values="report_grade", aggfunc="mean")
    if pivot.empty:
        st.info("No completed term grades available for the selected subjects.")
    else:
        pivot.columns = [f"Term {int(term)} avg" for term in pivot.columns]
        st.dataframe(pivot.reset_index().drop(columns=["subject_id"]).rename(columns={"subject_display": "Subject"}).round(2),
                     hide_index=True, use_container_width=True)
    st.markdown("**Subject summary**")
    by_subject["completion_rate"] = (by_subject["completed"] / by_subject["total"] * 100).round(1)
    st.dataframe(by_subject[["subject_display", "average_grade", "completed", "total", "completion_rate"]]
                 .sort_values("subject_display").rename(columns={"subject_display": "Subject",
                 "average_grade": "Average grade", "completed": "Completed", "total": "Records",
                 "completion_rate": "Completion %"}).round(2), hide_index=True, use_container_width=True)

with screening_tab:
    st.subheader("At-Risk Identifier & Needs Enrichment")
    st.caption(f"Configurable screening: At risk = average below {risk_below:g}; needs enrichment = average at least {enrichment_at:g}. "
               "Requires valid completed grades in every selected term. This is rule-based screening, not predictive modeling or an official school determination.")
    counts = screened["screening_group"].value_counts()
    a, b, c, d = st.columns(4)
    for col, label in zip((a,b,c,d), ("At risk", "Needs enrichment", "On track", "Insufficient data")):
        col.metric(label, int(counts.get(label, 0)))
    if screened.empty:
        st.info("No student-subject combinations available.")
    else:
        chart_counts = pd.DataFrame([{"Group": group, "Student-subject records": int(counts.get(group, 0))}
                                     for group in ("At risk", "On track", "Needs enrichment", "Insufficient data")])
        fig = px.bar(chart_counts, x="Group", y="Student-subject records", color="Group",
                     color_discrete_map=PALETTE)
        show_chart(fig, key="screening_counts")

    def show_screen_table(group: str, description: str):
        st.markdown(f"**{group}**")
        st.caption(description)
        frame = screened[screened["screening_group"].eq(group)].copy()
        if frame.empty:
            st.info("No matching students and subjects for the selected terms and cutoffs.")
            return
        output = frame[["student_display", "grade_level", "section_display", "subject_display",
                        "average_grade", "coverage"]].rename(columns={
                            "student_display": "Student", "grade_level": "Grade level", "section_display": "Section",
                            "subject_display": "Subject", "average_grade": "Average grade", "coverage": "Completed / selected terms"})
        st.dataframe(output.sort_values("Average grade", ascending=(group == "At risk")),
                     hide_index=True, use_container_width=True)

    left, right = st.columns(2)
    with left:
        show_screen_table("At risk", "Low completed grades; prioritize instructional support and review.")
    with right:
        show_screen_table("Needs enrichment", "High completed grades; consider advanced or enrichment activities.")
    show_screen_table("Insufficient data", "At least one selected term is missing, incomplete, or awaiting official transmutation. Review the missing information before screening.")

    st.download_button("Download screening summary (CSV)",
                       data=screened.to_csv(index=False).encode("utf-8-sig"),
                       file_name="edulite_screening_summary.csv", mime="text/csv")

st.divider()
st.caption("Privacy: This dashboard shows student academic records. Keep it on a restricted device or authenticated network; do not publish it publicly with identifiable student data. Data source: current SQLite fact records only. No database writes or grade recalculation.")
