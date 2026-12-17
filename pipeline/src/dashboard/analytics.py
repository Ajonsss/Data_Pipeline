"""Read-only EduLITE grade analytics. No grade calculation or database writes.

A completed numeric zero is valid; null/incomplete grades are not zero.
Classification is a configurable *screening heuristic*, not a prediction.
"""
from __future__ import annotations

from typing import Literal

import pandas as pd

GradeBasis = Literal["initial", "official"]
ELEMENTARY_GRADES = (1, 2, 3, 4, 5, 6)

REQUIRED_COLUMNS = {
    "student_id", "student_name", "grade_level", "section_id", "section_name",
    "subject_id", "subject_name", "term", "status", "initial_grade",
    "term_grade", "term_grade_status", "written_work_percentage",
    "performance_task_percentage", "summative_test_percentage", "batch_id",
    "is_current",
}


def count_excluded_non_elementary(raw: pd.DataFrame) -> int:
    """Count current rows whose grade_level is outside Elementary Grades 1-6."""
    if raw.empty or "grade_level" not in raw.columns:
        return 0
    current = raw.loc[raw["is_current"].eq(1)] if "is_current" in raw.columns else raw
    grades = pd.to_numeric(current["grade_level"], errors="coerce")
    return int((~grades.isin(ELEMENTARY_GRADES)).sum())


def prepare_grade_data(
    raw: pd.DataFrame,
    basis: GradeBasis = "initial",
    elementary_only: bool = True,
) -> pd.DataFrame:
    """Add reporting columns from existing grades. Do not fill missing values."""
    if basis not in ("initial", "official"):
        raise ValueError("basis must be 'initial' or 'official'")
    missing = REQUIRED_COLUMNS - set(raw.columns)
    if missing:
        raise ValueError("Missing SQLite columns: " + ", ".join(sorted(missing)))
    result = raw.loc[raw["is_current"].eq(1)].copy()
    result["grade_level"] = pd.to_numeric(result["grade_level"], errors="coerce")
    if elementary_only:
        result = result.loc[result["grade_level"].isin(ELEMENTARY_GRADES)].copy()
    result["grade_level"] = result["grade_level"].astype("Int64")
    result["term"] = pd.to_numeric(result["term"], errors="coerce")
    result["student_display"] = result["student_name"].fillna("").astype(str).str.strip()
    result["student_display"] = result["student_display"].mask(result["student_display"].eq(""), result["student_id"].astype(str))
    result["subject_display"] = result["subject_name"].fillna("").astype(str).str.strip()
    result["subject_display"] = result["subject_display"].mask(result["subject_display"].eq(""), result["subject_id"].astype(str))
    result["section_display"] = result["section_name"].fillna("").astype(str).str.strip()
    result["section_display"] = result["section_display"].mask(result["section_display"].eq(""), result["section_id"].astype(str))
    source = "initial_grade" if basis == "initial" else "term_grade"
    value = pd.to_numeric(result[source], errors="coerce")
    valid_status = result["status"].eq("COMPLETE")
    if basis == "official":
        valid_status &= result["term_grade_status"].eq("COMPLETE")
    result["report_grade"] = value.where(valid_status & value.between(0, 100))
    result["report_status"] = result["report_grade"].notna().map({True: "COMPLETE", False: "INCOMPLETE / PENDING"})
    return result


def classify_student_subjects(
    data: pd.DataFrame,
    selected_terms: list[int],
    at_risk_below: float = 75.0,
    enrichment_at_or_above: float = 90.0,
) -> pd.DataFrame:
    """One row per student+subject, with complete-term coverage required.

    Missing rows and pending grades yield "Insufficient data". A recorded grade of
    zero is included. This rule-based screen is *not* an ML risk prediction.
    """
    if not 0 <= at_risk_below < enrichment_at_or_above <= 100:
        raise ValueError("Thresholds must satisfy 0 <= risk < enrichment <= 100")
    wanted = sorted(set(int(term) for term in selected_terms))
    columns = ["student_id", "student_display", "grade_level", "section_display",
               "subject_id", "subject_display", "average_grade", "complete_terms",
               "expected_terms", "coverage", "screening_group"]
    if data.empty or not wanted:
        return pd.DataFrame(columns=columns)
    filtered = data[data["term"].isin(wanted)].copy()
    if filtered.empty:
        return pd.DataFrame(columns=columns)
    rows = []
    keys = ["student_id", "subject_id"]
    for (student_id, subject_id), grp in filtered.groupby(keys, dropna=False, sort=False):
        complete = grp.loc[grp["report_grade"].notna()]
        complete_terms = int(complete["term"].nunique())
        enough = complete_terms == len(wanted)
        mean = round(float(complete["report_grade"].mean()), 2) if complete_terms else None
        if not enough:
            category = "Insufficient data"
        elif mean < at_risk_below:
            category = "At risk"
        elif mean >= enrichment_at_or_above:
            category = "Needs enrichment"
        else:
            category = "On track"
        first = grp.iloc[0]
        rows.append({
            "student_id": student_id,
            "student_display": first["student_display"],
            "grade_level": first["grade_level"],
            "section_display": first["section_display"],
            "subject_id": subject_id,
            "subject_display": first["subject_display"],
            "average_grade": mean,
            "complete_terms": complete_terms,
            "expected_terms": len(wanted),
            "coverage": f"{complete_terms}/{len(wanted)}",
            "screening_group": category,
        })
    return pd.DataFrame(rows, columns=columns)


def summary_metrics(data: pd.DataFrame) -> dict:
    """Counts describe selected current rows and completed grade observations."""
    observed = data["report_grade"].dropna()
    return {
        "students": int(data["student_id"].nunique()),
        "subjects": int(data["subject_id"].nunique()),
        "term_records": int(len(data)),
        "complete_records": int(len(observed)),
        "incomplete_records": int(len(data) - len(observed)),
        "average_grade": float(observed.mean()) if len(observed) else None,
    }
