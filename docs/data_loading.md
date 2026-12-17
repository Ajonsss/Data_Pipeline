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

## 5. Post-Load Validation and Reconciliation

Post-load checks will be performed **inside the transaction, before commit**. They will verify reporting data against the approved term-grade input without repeating Cleaning or grading calculations.

| Check name | Target | Purpose | Validation criteria | Severity |
|---|---|---|---|---|
| Batch record count | `fact_term_grades` | Detect lost or extra rows for the batch. | Current rows tagged with the loaded batch ID equal received term-result count. | Critical |
| Load record reconciliation | Load counters | Confirm every received row has a recorded outcome. | `received = inserted + updated + rejected`; the sum uses Load-stage counters, not earlier Transformation exclusions. | Critical |
| Current snapshot count | `fact_term_grades.is_current` | Prevent stale facts appearing as current. | Total `is_current=1` fact rows equal the approved snapshot size. | Critical |
| Primary key uniqueness | `(student_id, subject_id, term)` | Prevent duplicate student grades. | Every expected key occurs exactly once in current batch results. | Critical |
| Foreign key integrity | Fact/dimension relationships | Prevent orphan records. | `PRAGMA foreign_key_check` returns no violations. | Critical |
| Required column completeness | Term-grade fact | Ensure identifying and grade-level fields exist. | No nulls in required student, subject, section, and grade-level columns; enforced term and batch constraints remain satisfied. | Critical |
| Exact field comparison | Every mapped target fact column | Ensure Loading has not modified calculated values. | Target values match the approved input for every target field; numeric comparisons use a narrow floating-point tolerance. | Critical |
| Initial grade aggregate | `initial_grade` | Detect aggregate value changes. | Sum of non-null source initial grades equals sum of matching target initial grades after rounding to six decimal places. | Critical |
| Official term grade aggregate | `term_grade` | Detect loss or inflation of official grades. | Sum of non-null approved term grades equals sum loaded for the batch. | Critical |
| Write/constraint errors | Whole transaction | Prevent partial publication. | No unhandled SQL or reconciliation error remains; otherwise roll back and mark the attempt `FAILED`. | Critical |

### 5.1 Record Reconciliation Rules

For each approved batch, Loading will reconcile the accepted Transformation input with the database writes using the following rule:

`records_received = records_inserted + records_updated + records_rejected`

For the Lab 5 reporting requirement, **records loaded** means the sum of newly inserted and updated fact records; therefore the equivalent relationship is:

`records_received = records_loaded + records_rejected`

Records excluded or rejected during earlier ETL stages will not be counted as Load-stage rejections because they are not part of the accepted Load input. In a successful, unrejected batch, each received term-grade record must correspond to exactly one inserted or updated result. Any unexplained difference will be treated as a critical reconciliation failure, and the entire transaction will be rolled back.

Additional reconciliation will confirm the number of current fact records, the uniqueness of their keys, and the equality of source and target grade values and aggregates. Numerical totals will be checked using the defined precision rules, not recalculated grades.

## 6. Load Metadata and Log Specification

### 6.1 Metadata Fields

The Load Stage will record structured metadata for each attempted batch. These fields will support monitoring, traceability, audit, recovery, and downstream notification.

| Field | Purpose | Example or format |
|---|---|---|
| `run_id` | Unique Loading execution ID. | `LOAD_YYYYMMDD_HHMMSS_<unique_suffix>` |
| `transformation_run_id` | Link to the exact approved Transformation run. | `TRN_YYYYMMDD_HHMMSS_<unique_suffix>` |
| `parent_extraction_run_id` | Link back to the Extraction handover. | `EXT_...` from approved manifest |
| `batch_id` | Logical batch identity and duplicate-load key. | `BATCH_<unique_id>` |
| `batch_window` | Source coverage period or batch scope. | Copied from approved manifest; format depends on upstream metadata. |
| `table_name` | Primary fact table being loaded. | `fact_term_grades` |
| `load_type` | Write behavior. | `INCREMENTAL_UPSERT_SCD1` |
| `target_database` | SQLite database path. | `data/warehouse/edulite_analytics.sqlite` |
| `start_time`, `end_time` | Start and end timestamps. | UTC ISO 8601 timestamps |
| `duration_seconds` | Measured duration of the Loading attempt. | Non-negative seconds (three-decimal rounding). |
| `status` | Execution result. | `SUCCESS`, `SKIPPED`, `MANUAL_REVIEW`, `FAILED` |
| `acceptance_decision` | Load-stage acceptance decision. | `APPROVED`, `MANUAL_REVIEW`, `REJECTED` |
| `pipeline_action` | Next step for the batch. | `PUBLISH_BATCH`, `HOLD_BATCH`, `STOP_AND_ROLLBACK`, `ALREADY_LOADED_NO_CHANGE` |
| `records_received` | Incoming transformed term-grade records. | Non-negative integer (from approved input) |
| `records_inserted` | New fact rows inserted. | Non-negative integer (from approved input) |
| `records_updated` | Existing fact keys updated. | Non-negative integer (zero if no update is needed) |
| `records_rejected` | Received rows not written due to batch rejection. | Non-negative integer; expected zero for an approved batch. |
| `per_table_counts` | Numbers of distinct dimensions and fact records processed. | JSON object keyed by table name. |
| `validation_results.pre_load` | Input, lineage, warning and readiness results. | `PASS` or warning details in an object. |
| `validation_results.post_load` | Database reconciliation results. | Object with `status: PASS` or `NOT_RUN`. |
| `retry_attempts` | Number of attempted SQLite lock retries. | Non-negative integer. |
| `rolled_back` | Whether a transaction rollback was performed. | `true` / `false` |
| `source_file_sha256` | Digest of approved output content for traceability. | SHA-256 hexadecimal per source filename. |
| `reviewer`, `remarks` | Human review accountability where an override is used. | Reviewer name / stated justification. |
| `error_code`, `error_message` | Failure type and explanation. | Error identifier / description; `null` when not applicable. |
| `code_version` | Version of `loading.py`. | Semantic version string (for example, `1.0.0`) |

The SQLite `load_batches` table will retain a subset of these fields for successfully committed batches (using `load_run_id` for the Loading execution identifier). Failed attempts and review holds will remain visible in the operational logs without being recorded as successful database loads.

### 6.2 Log Files and Usage

| Log file / table | Purpose |
|---|---|
| `data/logs/loading_logs.jsonl` | Per-attempt status, counts, lineage, pre/post validation, elapsed time, retry and rollback information, and error details. |
| `data/logs/loading_rejected_records.jsonl` | Index, identifying key, and reasons for individual invalid records detected during pre-load checks; no full rejected student record is copied. |
| `data/logs/loading_notifications.jsonl` | Event entries for successful, skipped, held, or failed loads, with intended recipient roles. |
| `load_batches` in SQLite | Durable audit of successful batch IDs, source run IDs, counts, validations, and reviewer details. |

Operational logs will help maintainers investigate failed or held batches and identify the relevant approval decisions. The SQLite audit table will support duplicate-load prevention and recovery. Notification events may be consumed by a monitoring system; sending email, chat, or push alerts will require a separate notification service.

### 6.3 Monitoring, Audit, and Recovery Use

Each Loading attempt should be traceable from the original Extraction run through the approved Transformation run and final batch ID. Monitoring will use status, timestamps, duration, validation summaries, and record counters to identify failures, holds, and abnormal loading times. Audit reviews will use the recorded approval decision, reviewer, remarks, source file digests, and target batch metadata.

For recovery, the Loading history will identify the last successfully committed batch and the precise approved snapshot needed for a safe rerun. A failed attempt must not be presented as a completed reporting batch.

## 7. Log Retention, Rejected Data, and Access

### 7.1 Retention Period and Storage

The proposed retention policy for Loading operational logs and rejected-record logs is **90 days**. This period is intended to provide time for troubleshooting, batch comparison, audit review, and recovery while limiting unnecessary accumulation of operational files.

| Material | Location | Retention rule |
|---|---|---|
| Loading execution logs | `data/logs/loading_logs.jsonl` | Included in 90-day operational-file retention. |
| Loading rejected-record logs | `data/logs/loading_rejected_records.jsonl` | Included in 90-day operational-file retention. |
| Loading notification/event logs | `data/logs/loading_notifications.jsonl` | Included in 90-day operational-file retention. |
| Archives of expired logs | `data/archive/` | Created as verified ZIP archives before deleting an eligible original file. |
| Successful Load audit table | SQLite `load_batches` | **Not** deleted by the operational-log retention script; a separate database-retention policy is required. |
| Approved Transformation snapshot | `data/handover/approved/` | Excluded from automated log deletion; separately governed as approved batch evidence. |
| Reporting database | `data/warehouse/*.sqlite` | Excluded from operational-log deletion; separate backup and retention rules are needed. |

The file-based retention rule will use **last-modified time**, rather than the timestamp of each JSONL entry. Frequently updated logs may therefore remain longer than 90 days. A separate record-level policy would be required to remove old entries from actively appended files.

### 7.2 Archiving, Deletion, and Retention Holds

The retention process should begin in **dry-run mode**. When retention is explicitly authorized, files older than the retention period will be archived in a verified ZIP before the original is deleted. A retention hold (`data/retention_hold.txt`) will suspend archiving and deletion when records are required for investigation, auditing, or recovery.

The **ETL Developer / Pipeline Maintainer** will review retention candidates and authorize deletion. Operating-system access rules must restrict who may read, write, archive, and delete the files; the retention process itself does not provide identity management.

### 7.3 Access Permissions and Backup

| Role | Planned permission policy | Enforcement requirement |
|---|---|---|
| ETL Developer / Data Engineer | Read approved handover; write reporting database and execution logs; perform documented manual reviews. | Filesystem permissions and recorded reviewer details; independent identity verification is required. |
| Reporting / Dashboard Maintainer | Read published reporting data and completion notices. | Read-only access must be configured in the host environment. |
| Pipeline Administrator | Manage backups, archive access, and authorized deletion. | Host filesystem permissions and documented administrator procedures. |

**Backup before major loads:** The proposed policy is to back up the SQLite database before the first production load and before major schema upgrades, verify restoration periodically, and preserve approved Transformation handovers for recovery. Automated backup is a separate planned operational control.

Operational logs and rejected-record references must remain available until the retention period expires and any active troubleshooting, auditing, or recovery hold has ended. Sensitive student data should only be accessible to authorized staff; logs favor identifying keys and error reasons rather than entire rejected records.


Each pre-load check will contribute to a `PASS`, `WARNING`, or `FAILED` result. Warnings alone will not authorize publication; approval requires an identified reviewer and written remarks. A critical failure cannot be approved by exception.

## 8. Load Acceptance, Rollback, and Completion Rules

### 8.1 Acceptance Decision Rules

| Validation condition | Acceptance criteria | Decision | Pipeline action | Automatic / manual | Responsible role |
|---|---|---|---|---|---|
| Approved Transformation handover; no critical failures; no unreviewed warnings; post-load checks pass. | Approved source and exact reconciliation; committed transaction. | `APPROVED` / `SUCCESS` | `PUBLISH_BATCH` | Automatic | Loading application / ETL Developer oversight |
| Approved handover and valid records, but at least one non-critical grade or name warning. | Critical checks pass, reviewer authorization not yet supplied. | `MANUAL_REVIEW` | `HOLD_BATCH`; no rows written. | Manual review required | ETL Developer / Data Engineer |
| Warnings reviewed with nonempty reviewer and remarks; no critical failure; post-load checks pass. | Explicit `--approve-warnings` decision with reasons. | `APPROVED` / `SUCCESS` | `PUBLISH_BATCH` | Manual approval followed by automatic loading checks | Authorized ETL reviewer |
| Missing/unapproved handover; bad record, count, schema, reference, or reconciliation. | One or more critical checks fail. | `REJECTED` / `FAILED` | `STOP_AND_ROLLBACK`; no committed data from the failed attempt. | Automatic rejection | ETL Developer / Pipeline Maintainer investigates |
| Same batch was previously loaded successfully from the same Transformation run. | Matching successful `batch_id` audit entry exists. | `APPROVED` / `SKIPPED` | `ALREADY_LOADED_NO_CHANGE` | Automatic | Loading application |

**Manual review must not override any critical validation failure.** The responsible reviewer must inspect missing official grades and descriptive-field warnings before publication, record a justification, and comply with the organization's approval and identity-verification procedures.

### 8.2 Failure, Retry, and Rollback Policy

- **Whole-batch atomicity:** Dimensions, term facts, and successful-batch metadata are committed together. A critical database or post-load error triggers rollback.
- **Automatic retries:** Only SQLite lock/busy errors qualify for the built-in retry loop; default **2 retries** with a **2-second** delay. Connection errors, invalid data, and schema mismatches require diagnosis rather than blind retries.
- **Handling rejected batches:** Loading returns `FAILED`, records error details, and emits a failure event addressed to the ETL Developer / Pipeline Maintainer role in the event log. When the batch is rejected as a whole, its received rows are counted as not loaded; individual invalid-record reasons are separately logged when available.
- **Handling review holds:** Loading returns `MANUAL_REVIEW` and commits **zero** new records whenever non-critical warnings are present (including `INCOMPLETE` term results with `null` `term_grade`). After warnings are reviewed, the approved Transformation run can be loaded directly using `--approve-warnings` with documented `--reviewer` and `--remarks`.
- **Notifications:** Recipient roles and messages will be recorded in `loading_notifications.jsonl`. Automatic delivery by email, dashboard, or external messaging is a proposed integration outside the Load Stage.

### 8.3 Completion and Downstream Handover

A completed batch will be made available for reporting only after a `SUCCESS` decision and successful database commit. Reports should filter `fact_term_grades.is_current=1` and join the fact table to `dim_students`, `dim_sections`, and `dim_subjects` when additional context is needed. The completion record will include the batch ID, Transformation run ID, final status, inserted/updated/rejected counts, validation summaries, and duration.



### 8.4 Verification and Rerun Procedure

The verification and rerun procedure will follow these steps:

1. Confirm that the selected Transformation handover is approved and that its run ID, batch ID, and output files are consistent.
2. Perform the pre-load checks and record any non-critical warnings before attempting database writes.
3. Load the approved snapshot within one transaction, then reconcile the written data and record the final decision.
4. If the batch requires manual review, hold publication until an authorized reviewer records a decision and justification.
5. If a critical check fails, investigate the error, preserve the failure logs, and retry the same approved snapshot only after the issue is corrected.
6. If a successful batch is submitted again, verify that no duplicate records are created and the result is recorded as `SKIPPED`.

The proposed verification plan will test successful loads, approved and unapproved handovers, required-field and schema failures, duplicate batches, changed records, rollback behavior, and source-to-target reconciliation. The details of an individual test execution are not part of this specification.

## 9. Common Load Problems and Mitigation

| Problem | Possible cause | Impact on loading | Mitigation / handling |
|---|---|---|---|
| Missing approved handover | Transformation Acceptance returned `MANUAL_REVIEW` or `REJECTED`, or its manifest is missing. | Loading cannot start; reporting batch is withheld. | Review acceptance warnings or correct the rejected batch. Use `verify_load_eligibility()` and load only a manifest with `APPROVED` / `PROCEED_TO_LOAD`. |
| Duplicate load of an already successful batch | Operator reruns the same Transformation batch. | Potential duplicate rows or inflated analytics if not controlled. | Check `load_batches.batch_id`; return `SKIPPED` for the same successful run and use natural-key upserts for new approved batches. |
| Conflicting batch ID | Same `batch_id` is associated with another Transformation run. | Incorrect lineage and ambiguous audit history. | Reject the conflicting reuse and resolve the upstream identifier issue. |
| Foreign-key or missing identifier error | Student, section, or subject ID is missing, invalid, or inconsistent. | Orphan facts or failed inserts. | Validate IDs and intra-batch dimension consistency; insert dimensions first; enable SQLite foreign keys; reject and roll back on failure. |
| Target schema mismatch | Table was edited, column type changed, or required PK/FK missing. | Load statements or reporting queries may fail or corrupt expectations. | Compare SQLite table metadata to the Load contract; stop the batch, update schema deliberately, then rerun the same approved snapshot. |
| Database locked or busy | Another writer holds an SQLite transaction during the load. | Insertion is delayed or blocked. | Retry lock errors twice with two-second intervals by default; reduce overlapping writes or schedule Loading during a quieter period. |
| Insufficient disk space | The SQLite target disk has too little free capacity. | Failed transaction or unavailable reporting database. | Check the loader's free-space threshold before writing; free or provision storage and rerun after confirming the issue is resolved. |
| Partial load after an error | Database write, constraint, or post-load reconciliation fails partway through. | Dimensions and facts could become inconsistent. | Keep a single `BEGIN IMMEDIATE` transaction, validate before commit, issue `ROLLBACK` on failure, and reconcile on rerun. |
| Input count or student–subject mismatch | Manifest refers to a wrong, incomplete, or changed Transformation snapshot. | Missing or duplicated student grade results. | Reject before insertion; verify approved file locations, record counts, JSON structure, and student–subject pair reconciliation. |
| Missing official term grades | Transformation has incomplete results (such as from missing/blank assessment scores or missing required summative assessments) or awaiting-transmutation results. | Published reports show those records as `INCOMPLETE / PENDING` and screen affected student-subjects as `Insufficient data`. | Keep grade values unchanged and null where applicable; hold on a non-critical warning until the reviewer approves (`--approve-warnings`) or the upstream problem is corrected. |
| Unexpected changes to calculated values | Incorrect flattening or an unexpected change to the Transformation output contract. | Inaccurate dashboard grades or summaries. | Compare every mapped target value to the approved input; reject and roll back when any required value changes. |
| Loading takes longer than planned | Large fact snapshot, constrained storage, or concurrent SQLite writes. | Reporting becomes available later than expected. | Review duration logs, indexes, batch size, and the configured schedule; tune the database and keep full-batch reconciliation enabled. |
| No external notification received | The pipeline writes an event log but has no delivery connector. | Dashboard users may not know new results are ready. | Monitor `loading_notifications.jsonl` or add an approved downstream notification integration. |
| Old operational log files accumulate | Retention was not executed or active log files remain recently modified. | Rising storage consumption and harder log maintenance. | Run retention dry-run first; archive and verify expired files with `--apply` when authorized; honor `retention_hold.txt`. |

## Expected Output and Completion Summary

The Load Stage is expected to produce an SQLite reporting database containing section, subject, and student dimensions, student-subject-term grade facts, current/inactive record indicators, and a successful-batch audit table. Each attempted batch will also generate Loading metadata, validation outcomes, and relevant error or notification events so that the process can be monitored, traced, audited, and recovered.

A batch will be considered complete only when the Transformation handover is approved, all critical pre-load and post-load checks pass, the records reconcile with the approved input, and the database transaction commits successfully. Non-critical warnings will require a documented review before publication. Failed or rejected batches will not publish partial data.

Automatic scheduling, independently enforced user roles, external message delivery, and automatic pre-load database backups are proposed deployment controls rather than requirements assumed to be active within Loading. No Extraction or Transformation business logic will be repeated during this stage.

