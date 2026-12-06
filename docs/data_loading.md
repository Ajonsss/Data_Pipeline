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

## 2. Target Tables and Column Specification

### 2.1 Target Table Overview

| Table | Type | Purpose / reason for inclusion | Primary or match key | Relationships / key constraints |
|---|---|---|---|---|
| `dim_sections` | Dimension | Resolve student section names in reports. | `section_id` (`TEXT`, PK) | `section_id` NOT NULL and unique through PK. |
| `dim_subjects` | Dimension | Resolve subject names used in term-grade reporting. | `subject_id` (`TEXT`, PK) | `subject_id` NOT NULL and unique through PK. |
| `dim_students` | Dimension | Identify students, grade levels, and their section assignments. | `student_id` (`TEXT`, PK) | `section_id` FK to `dim_sections`; `grade_level` positive integer. |
| `fact_term_grades` | Fact | Store each student's already-calculated term result for a subject. | Composite PK `(student_id, subject_id, term)` | FKs to student, section, and subject dimensions; permitted term and grade domains. |
| `load_batches` | Audit / control | Trace successful loads and detect previously completed batches. | `batch_id` (`TEXT`, PK) | Stores linked run IDs, batch window, row counts, validation evidence, and reviewer details. |

The proposed target will use SQLite's standard `main` schema, without separate staging tables or partitions.

### 2.2 Important Columns, Data Types, and Constraints

**`dim_sections`**

| Column | Type | Rule / use |
|---|---|---|
| `section_id` | `TEXT` | Primary key; NOT NULL; match key for section upsert. |
| `section_name` | `TEXT` | Nullable descriptive label; overwritten if revised. |

**`dim_subjects`**

| Column | Type | Rule / use |
|---|---|---|
| `subject_id` | `TEXT` | Primary key; NOT NULL; match key for subject upsert. |
| `subject_name` | `TEXT` | Nullable descriptive label; overwritten if revised. |

**`dim_students`**

| Column | Type | Rule / use |
|---|---|---|
| `student_id` | `TEXT` | Primary key; NOT NULL; match key for student upsert. |
| `student_name` | `TEXT` | Nullable student display name. |
| `grade_level` | `INTEGER` | NOT NULL; positive integer CHECK. |
| `section_id` | `TEXT` | NOT NULL; foreign key to `dim_sections.section_id`. |

**`fact_term_grades`**

| Column | Type | Rule / use |
|---|---|---|
| `student_id` | `TEXT` | NOT NULL; FK to `dim_students`; part of composite PK. |
| `student_name` | `TEXT` | Nullable descriptive snapshot value. |
| `grade_level` | `INTEGER` | NOT NULL; positive integer. |
| `section_id` | `TEXT` | NOT NULL; FK to `dim_sections`. |
| `section_name` | `TEXT` | Nullable descriptive snapshot value. |
| `subject_id` | `TEXT` | NOT NULL; FK to `dim_subjects`; part of composite PK. |
| `subject_name` | `TEXT` | Nullable descriptive snapshot value. |
| `term` | `INTEGER` | NOT NULL; one of **1, 2, 3**; part of composite PK. |
| `status` | `TEXT` | NOT NULL; `COMPLETE` or `INCOMPLETE`. |
| `written_work_percentage` | `REAL` | Nullable; otherwise 0–100. |
| `performance_task_percentage` | `REAL` | Nullable; otherwise 0–100. |
| `summative_test_percentage` | `REAL` | Nullable; otherwise 0–100. |
| `initial_grade` | `REAL` | Nullable; otherwise 0–100, subject to its status consistency rule. |
| `term_grade` | `INTEGER` | Nullable when unavailable; otherwise official whole-number grade **0–100**. |
| `term_grade_status` | `TEXT` | NOT NULL; `COMPLETE`, `INCOMPLETE`, or `AWAITING_TRANSMUTATION`. |
| `batch_id` | `TEXT` | NOT NULL; identifies the latest batch that inserted or updated this fact. |
| `is_current` | `INTEGER` | NOT NULL; default `1`; CHECK value is `0` or `1`. |

**`load_batches` — important audit columns**

| Column(s) | Type | Rule / purpose |
|---|---|---|
| `batch_id` | `TEXT` | Primary key; prevents duplicate successful batch processing. |
| `load_run_id`, `transformation_run_id` | `TEXT` | NOT NULL; trace the load to its Transformation execution. |
| `parent_extraction_run_id`, `batch_window` | `TEXT` | Nullable lineage information copied from the manifest. |
| `load_type`, `target_table`, `start_time`, `end_time`, `status` | `TEXT` | NOT NULL; method, target, timestamps, and outcome. |
| `records_received`, `records_inserted`, `records_updated`, `records_rejected` | `INTEGER` | NOT NULL; per-batch reconciliation counters. |
| `validation_results` | `TEXT` | NOT NULL; JSON-encoded pre-load and post-load results. |
| `duration_seconds` | `REAL` | NOT NULL; measured Loading duration. |
| `code_version` | `TEXT` | NOT NULL; Loading program version. |
| `reviewer`, `remarks`, `error_message` | `TEXT` | Nullable; manual review and error context when applicable. |

### 2.3 Primary Keys, Foreign Keys, Indexes, and History

- **Primary keys:** `dim_sections.section_id`, `dim_subjects.subject_id`, `dim_students.student_id`, `load_batches.batch_id`, and the three-column fact key. SQLite PK constraints provide uniqueness and support matching.
- **Foreign keys:** `dim_students.section_id → dim_sections.section_id`; `fact_term_grades.student_id → dim_students.student_id`; `fact_term_grades.section_id → dim_sections.section_id`; `fact_term_grades.subject_id → dim_subjects.subject_id`. Enforcement is enabled using `PRAGMA foreign_keys=ON`.
- **Explicit indexes:** `idx_fact_term_grades_batch` on `fact_term_grades(batch_id)` and `idx_fact_term_grades_subject` on `fact_term_grades(subject_id)`.
- **Current-state field:** `fact_term_grades.is_current` distinguishes keys present in the most recent successful snapshot from keys no longer present. Because matching records will be overwritten, the design does **not** provide full SCD Type 2 history; fields such as `effective_from` and `effective_to` are not included.
- **Source-to-target mapping:** `components.written_work.percentage → written_work_percentage`; `components.performance_task.percentage → performance_task_percentage`; `components.summative_test.component_percentage → summative_test_percentage`. All other target grade fields are copied from their matching transformed fields. Grades will not be recalculated.

## 3. Load Strategy and Rules

### 3.1 Load Type and Write Logic

| Table | Load type | Write operation | Match key | On failure |
|---|---|---|---|---|
| `dim_sections` | Incremental / SCD Type 1 | Insert new section, update existing name. | `section_id` | Roll back batch and stop. |
| `dim_subjects` | Incremental / SCD Type 1 | Insert new subject, update existing name. | `subject_id` | Roll back batch and stop. |
| `dim_students` | Incremental / SCD Type 1 | Insert new student, update descriptive and section fields. | `student_id` | Roll back batch and stop. |
| `fact_term_grades` | Incremental upsert of a complete approved snapshot | Insert new fact keys; update existing keys; mark missing older keys `is_current=0`. | `(student_id, subject_id, term)` | Roll back batch and stop. |
| `load_batches` | Batch audit insert / guarded update | Store one successful Load result per batch ID. | `batch_id` | Roll back batch and stop. |

Each incoming batch is expected to represent a **complete approved snapshot**. The proposed database operation will use upserts rather than truncating and reloading entire tables, providing current-state reporting without duplicating existing term results.

### 3.2 Changing, Deleted, and Late-Arriving Data

- **Changed records:** An existing student, section, subject, or term-grade key is updated in place (SCD Type 1 behavior).
- **Records omitted from a later approved complete snapshot:** Fact keys not present in the latest snapshot are changed to `is_current=0`, not physically removed. Current reports must filter on `is_current=1`.
- **Late-arriving or corrected grades:** A subsequent approved Transformation batch will be able to upsert the corrected key and replace its current values. The Load Stage will not separately reconstruct historical grade values for late arrivals.
- **Schema changes:** Missing, extra, or incorrectly typed target columns cause a critical schema-check failure; invalid source record structure also stops the batch. The schema must be deliberately updated and retested before loading a changed data contract.
- **Unknown or unmatched dimensions:** The pipeline does not insert synthetic “Unknown” dimension members. Dimensions are built from the validated term-grade records first; invalid identifiers or conflicting dimension attributes cause the batch to be rejected.

### 3.3 Load Order, Transaction, and Rollback

The Load Stage will open the SQLite target, enable foreign-key enforcement, validate the target schema, and begin a `BEGIN IMMEDIATE` transaction. The transaction will:

1. Checks `load_batches` for a previously successful use of the batch ID.
2. Upserts section, subject, and student dimensions.
3. Upserts term-grade facts and updates current/inactive flags.
4. Performs all post-load reconciliation checks **before** commit.
5. Inserts or updates the successful `load_batches` audit entry and issues `COMMIT`.

Any write error, critical constraint failure, or failed reconciliation will trigger `ROLLBACK` so that no partial fact-and-dimension batch is committed. Failed attempts will be recorded in Loading logs. Target tables may exist before the transaction begins; that does not authorize a partial data load.

### 3.4 Rerun, Recovery, and Idempotency

The primary idempotency control will be `load_batches.batch_id`. A successfully completed batch must not be loaded again; the expected action is `SKIPPED` with no data changes when the batch ID and Transformation run match. A batch ID already associated with another successful Transformation run will be rejected. A batch that failed before commit may be rerun after its cause is corrected.

The proposed retry policy allows up to **two additional attempts** for SQLite lock/busy errors, with a **two-second wait** between retries. Other failures require investigation before rerunning. Non-critical review holds may be released only with recorded reviewer approval and remarks; critical failures cannot be overridden. Recovery should reuse the same approved source snapshot without recalculating grades.

## 4. Pre-Load Validation Checks

The following checks will be performed before writing new fact data. **Critical** failures must stop Loading; **non-critical** warnings will hold the batch until reviewed.

| Check name | Target | Purpose | Measurable validation criteria | Severity |
|---|---|---|---|---|
| Approved handover status | Transformation manifest | Prevent unapproved publication. | `acceptance_decision=APPROVED` and `pipeline_action=PROCEED_TO_LOAD`; requested run ID matches manifest. | Critical |
| Handover completeness | Three approved JSON outputs | Ensure exact batch evidence is present. | Exactly three expected filenames; approved paths exist within the run's output folder; files parse as arrays of objects. | Critical |
| Input counts and lineage | Manifest and output records | Prevent wrong-batch or incomplete input. | Each output count equals manifest count; term count equals `record_counts.records_output`; run and batch IDs are valid. | Critical |
| Student–subject reconciliation | `student_subject_results.json`, `term_grade_results.json` | Detect missing or duplicated groups. | Distinct `(student_id, subject_id)` pairs match between files; no duplicate summary pair. | Critical |
| Exclusion explanations | `excluded_records.json` | Confirm excluded records remain explained. | Every excluded record has a nonempty `reason`. | Critical |
| Required fields and domains | `fact_term_grades` input | Enforce the reporting contract. | IDs, batch ID, grade level, term, status, and grade-status consistency pass; term 1–3; percentages and initial grade 0–100 when present; official term grade null or integer 0–100. | Critical |
| Natural-key uniqueness | Input term results | Prevent duplicate fact entries. | No duplicate `(student_id, subject_id, term)` keys. | Critical |
| Consistent dimension attributes | Input dimension identifiers | Avoid contradictory parent records. | No conflicting name, grade-level, or section values for the same applicable dimension key within the batch. | Critical |
| Missing official grade / description | Optional term-grade and name columns | Identify incomplete report values without inventing them. | Null official term grade or null descriptive name produces a warning; load is held pending review. | Non-critical |
| Database connection and write access | SQLite target | Ensure the target can be written. | Target directory is usable; SQLite connection succeeds; transaction can start; errors stop or follow the configured lock retry policy. | Critical |
| Target schema and constraints | All five target tables | Prevent mismatched table definitions. | Expected tables/columns and declared types and primary keys match; required foreign keys are present and enabled; `PRAGMA quick_check` returns `ok`. | Critical |
| Storage capacity | Target filesystem | Reduce risk of disk-full loading. | Free bytes are at least `1 MiB + (4 × approved source bytes)` according to the loader's estimate. | Critical |
| Duplicate-batch check | `load_batches.batch_id` | Prevent double insertion. | A prior successful identical batch is skipped; conflicting reuse of its batch ID by another Transformation run is rejected. | Critical / controlled skip |

Each pre-load check will contribute to a `PASS`, `WARNING`, or `FAILED` result. Warnings alone will not authorize publication; approval requires an identified reviewer and written remarks. A critical failure cannot be approved by exception.




