# Data Loading Documentation

## 1. Load Source and Target Specification

### 1.1 Load Input

The Load Stage will use the versioned JSON outputs handed over by **Transformation Acceptance**, rather than selecting unapproved or changeable working outputs. The approved handover manifest will identify the Transformation run, batch, and exact files eligible for loading.

| Load input | Location / purpose | Loading usage |
|---|---|---|
| Approved handover manifest | `data/handover/approved/<transformation_run_id>.json` | Confirms `APPROVED` and `PROCEED_TO_LOAD`; identifies the batch, source files, run lineage, counts, and batch window. |
| `term_grade_results.json` | `data/handover/approved/<transformation_run_id>/outputs/` | **Primary Load input**; supplies one result per student, subject, and term. |
| `student_subject_results.json` | Same approved output folder | Used to reconcile student–subject combinations; not inserted as an independent target table. |
| `excluded_records.json` | Same approved output folder | Used to verify excluded-record explanations; records excluded by Transformation are **not** loaded or counted as Load rejections. |

Each source file is expected to contain an array of JSON objects. Before loading, the stage will verify that the three expected outputs are available within the approved run folder, follow the defined structure, and match the manifest's record counts. The approved source files will be identified by SHA-256 digests for traceability; independently authenticated digests are not part of the proposed contract unless separately provided.

The following identifiers will be taken from the approved manifest:

- **Transformation run ID:** `transformation_run_id`, identifying the approved Transformation execution.
- **Parent Extraction run ID:** `parent_extraction_run_id`, identifying its Extraction source.
- **Batch ID:** `batch_id`, used for duplicate-batch protection and Load audit history.
- **Batch window:** `batch_window`, preserved exactly as provided by Transformation; Loading does not invent a new source date range.

### 1.2 Target System

| Item | Specification |
|---|---|
| Target name | EduLITE Assessment Analytics Reporting Database |
| Target purpose | Store term-grade facts and related student, section, and subject dimensions for reporting and analysis. |
| Database management system | **SQLite** |
| Database location | `data/warehouse/edulite_analytics.sqlite` (default) |
| Logical schema | SQLite `main` schema containing `dim_sections`, `dim_subjects`, `dim_students`, `fact_term_grades`, and `load_batches`. |
| Schema definition | Target-table and constraint specifications described in Section 2, with `target_schema.sql` as the schema reference. |
| Proposed processing script | `src/pipeline/loading.py` |

The SQLite database will serve as the reporting target. It is separate from the MongoDB source system used before the ETL handover.

### 1.3 Load Method and Schedule

- **Technology:** Python 3, Python's `sqlite3` module, SQL table creation, parameterized statements, and `executemany` for fact-record upserts.
- **Load method:** A bounded batch of approved term-grade results is written through **incremental upserts**. Dimensions are matched by their identifiers; facts are matched by `(student_id, subject_id, term)`.
- **Batch processing:** Each run represents an approved Transformation snapshot. Existing matching records will be updated; new keys will be inserted. Keys absent from the new snapshot will be marked inactive rather than deleted.
- **Execution:** Loading will be triggered after successful Transformation Acceptance, either as the next ETL stage or as a controlled continuation of an already approved Transformation batch.
- **Frequency and schedule:** Loading is planned to run after each approved daily Transformation batch, with manual continuation when a review hold is resolved. Automatic scheduling will require a configured scheduler or deployment; the Load Stage itself does not define a fixed time-based schedule.
- **Expected completion window:** The proposed operating target is to finish loading within **15 minutes after approval**, subject to batch size, target capacity, and database locks. This target must be measured and reviewed during deployment; it is not a hard execution timeout.

### 1.4 Load Scope and Expected Counts

The target tables will be written in dependency order: **`dim_sections` → `dim_subjects` → `dim_students` → `fact_term_grades` → `load_batches`**. `load_batches` will store the successful batch audit record in the same transaction as the reporting data.

The expected number of fact records in each batch will be taken from the approved manifest's `record_counts.records_output` and compared with the number of entries in `term_grade_results.json`. No fixed number of records is assumed. The expected dimension-row counts will be based on the distinct section, subject, and student identifiers represented in the approved batch.

### 1.5 Limitations and Assumptions

- Loading will require a valid, approved Transformation handover. Pending-review and rejected Transformation batches must not be loaded.
- The execution account will need read access to approved handover files and write access to `data/warehouse/` and `data/logs/`. Access restrictions must be set through operating-system permissions because SQLite does not provide the proposed role separation by itself.
- The proposed execution role is **ETL Developer / Data Engineer**. Reporting and dashboard maintainers should have read-only access to published data, while deletion and backup operations should be restricted to the Pipeline Administrator. These roles will need to be enforced by the deployment environment.
- SQLite permits competing readers but concurrent writes can produce `database is locked`. The Load Stage will retry qualifying lock errors according to its defined policy.
- Storage readiness will be checked using an estimate of **1 MiB plus four times the approved input bytes**. This provides an initial threshold rather than a guarantee of the final database size.
- Current-state reporting will use the most recent approved snapshot; full SCD Type 2 grade-value history is not in scope.
- File-path boundaries, input counts, and source structures will be checked; SHA-256 digests will be recorded for traceability. Signed or independently stored checksum authentication is outside the defined load contract.
- Data retrieval remains separate from the Extraction → Transformation → Loading workflow and is outside the Load Stage.

