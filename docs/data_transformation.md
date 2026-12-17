# Data Transformation Documentation

## 1. Transformation Input and Processing Specification

### 1.1 Input Source

The Transformation Input and Processing Stage receives the verified, run-specific JSON handover created by Extraction. It validates the Extraction run and handover manifest, then processes the five datasets without connecting to MongoDB or retrieving new source records.

- **Input Source:** Verified, run-specific Extraction handover and its manifest.
- **Format:** JSON files.
- **Input Location:** `data/handover/extraction/<extraction_run_id>/`
- **Extraction Metadata:** `data/logs/extraction_logs.jsonl` and `handover_manifest.json` in the handover directory.
- **Extraction Run ID:** Obtained from the latest successful Extraction summary and its matching manifest; format `EXT_YYYYMMDD_HHMMSS_microseconds_suffix`.
- **Batch Window:** `FULL`, covering all records in the selected successful full Extraction snapshot.

The input consists of the following files:

| Input File | Description |
|---|---|
| `students.json` | Student records, including names, grade levels, and section references. |
| `sections.json` | Section records used to identify students' class sections. |
| `subjects.json` | Subject records used to identify academic subjects. |
| `assessments.json` | Assessment records, including subject references and total items. |
| `assessmentScores.json` | Student assessment scores linked to students and assessments. |

Before processing, the stage verifies that the **latest Extraction attempt** succeeded, all five handover files exist, and their counts and SHA-256 digests match the Extraction log and manifest. A newer failed attempt blocks processing; an older success is not substituted.

### 1.2 Batch Processing Method

The batch processing method uses Python scripts to validate the Extraction handover, profile the data, clean records, calculate grades, validate results, and evaluate Transformation Acceptance.

- **Processing Technology:** Python, JSON processing, and `bson.json_util` for MongoDB-compatible data where needed.
- **Processing Script:** `transformation_input.py` verifies the Extraction snapshot and prepares the input for subsequent stages.
- **Batch Frequency:** The batch is processed after a verified Extraction handover. Manual execution is supported; timed execution depends on a configured Prefect deployment or scheduler.
- **Batch Size:** Full-batch processing of all records from the verified Extraction snapshot, without a fixed record limit or incremental time window.
- **Failure Handling:** A failed latest Extraction attempt or mismatched handover files, counts, or checksums stops processing. Recovery requires a verified snapshot; Transformation does not retrieve MongoDB data.
- **Rerun and Idempotency:** A rerun validates its Extraction snapshot, recalculates the corresponding outputs, and records a new run and batch identifier. Loading handles duplicate-batch checks and record upserts so repeated delivery does not inflate reporting totals.

The processing sequence is:

1. **Stage 1 – Extraction:** `extraction.py` validates the prepared JSON datasets and publishes a verified snapshot under `data/handover/extraction/<extraction_run_id>/`.
2. **Transformation Input:** `transformation_input.py` verifies the latest successful Extraction run, manifest, file counts, and checksums.
3. **Data Profiling:** `data_profiling.py` examines the verified input and generates `data/profiling/data_quality_issues.csv`.
4. **Data Cleaning:** `data_cleaning.py` validates, standardizes, and saves accepted records in `data/cleaned/`.
5. **Transformation:** `transformation.py` calculates term-level results and writes three transformed JSON outputs.
6. **Transformation Validation:** `transformation_validation.py` checks schema, identifiers, grading calculations, and warnings.
7. **Transformation Acceptance:** `transformation_acceptance.py` approves, holds, or rejects batches and creates the corresponding handover for Loading.

These steps execute in the specified order. Timed execution depends on a configured scheduler or Prefect deployment.

### 1.3 Transformation Scope

The input-processing workflow covers the five JSON files handed over by Extraction: students, sections, subjects, assessments, and assessment scores.

The processing scope includes:

- **Input validation:** Verify the expected files, required fields, and record counts against the extraction handover.
- **Data profiling:** Identify missing required values, duplicate identifiers, invalid data types or values, assessment scores exceeding the assessment's total items, broken references, and unnecessary whitespace.
- **Data cleaning:** Standardize text by trimming leading and trailing whitespace, validate required fields and numeric values, identify duplicate records, and flag or reject records with invalid values or broken references according to the defined cleaning rules.
- **Output preparation:** Generate profiling reports, cleaned JSON datasets, term-level grading outputs, exclusion records, validation summaries, and acceptance handovers for Loading.

Assessment percentages, weighted Initial Grades, official Term Grade transmutation when configured, and Final Grades are calculated in Transformation, not in Extraction or Loading.

### 1.4 Dependencies and Assumptions

The Transformation Stage depends on a successful, verified Extraction snapshot, matching handover metadata, and readable JSON datasets. Loading depends on a separate approved Transformation Acceptance handover.

The processing order follows the relationships between the records:

1. **Sections and Subjects:** Provide reference identifiers for validating student and assessment records.
2. **Students:** Reference their corresponding sections.
3. **Assessments:** Reference their corresponding subjects.
4. **Assessment Scores:** Reference their corresponding students and assessments.

The workflow assumes that the extracted files follow the expected JSON structure, contain the identifiers needed to validate record relationships, and are accurately represented in the extraction logs.

The source datasets in `data/raw/` may change between runs. Transformation therefore uses the versioned, checksum-verified Extraction handover. Record counts and SHA-256 digests associate each snapshot with its Extraction run.

If a required reference record is missing, Cleaning rejects the affected record according to its reference-integrity rules. Transformation does not re-extract missing information from MongoDB.

## 2. Data Profiling and Issue Identification

### 2.1 Purpose

Data Profiling examines the five JSON datasets from the verified Extraction handover before Cleaning. It does not retrieve source records or modify handover files.

The profiling process examines five files: `students.json`, `sections.json`, `subjects.json`, `assessments.json`, and `assessmentScores.json`. It checks for missing required values, duplicate identifiers, invalid data types or values, broken references, assessment scores exceeding the total assessment items, and unnecessary whitespace.

### 2.2 Data Quality Issues and Treatment

The following table defines the data quality issues and their associated Cleaning treatments. Examples are illustrative; affected-record counts are determined during each Profiling run.

| Table or File | Column | Issue Type | Example | Affected Records | Planned Treatment |
|---|---|---|---|---|---|
| `students.json` | `name` | Missing value | `null` or missing field | Recorded per profiling run | Flag or reject records with missing required fields (Rule C-01) |
| `students.json` | `_id` | Duplicate identifier | Same identifier appearing more than once | Recorded per profiling run | Keep the first occurrence and reject subsequent duplicates (Rule C-02) |
| `students.json` | `name` | Unnecessary whitespace | `"  Juan Dela Cruz  "` | Recorded per profiling run | Remove leading and trailing whitespace (Rule S-01) |
| `students.json` | `grade` | Invalid data type or value | `"Grade 5"` or `0` | Recorded per profiling run | Validate the numeric type and acceptable value (Rules C-03 and C-04) |
| `sections.json` | `_id` | Duplicate identifier | Same section identifier appearing more than once | Recorded per profiling run | Keep the first occurrence and reject subsequent duplicates (Rule C-02) |
| `subjects.json` | `name` | Missing value or unnecessary whitespace | `null` or `" Mathematics "` | Recorded per profiling run | Flag missing required fields (Rule C-01) and trim whitespace (Rule S-01) |
| `assessments.json` | `totalItems` | Invalid data type or value | `"20"` or `0` | Recorded per profiling run | Validate the numeric type and require a positive value (Rules C-03 and C-04) |
| `assessments.json` | `subjectId` | Broken reference | Identifier does not exist in `subjects.json` | Recorded per profiling run | Reject or flag records with missing references (Rule C-05) |
| `assessmentScores.json` | `score` | Invalid data type or value | `"15"` or `-2` | Recorded per profiling run | Validate the numeric type and acceptable range (Rules C-03 and C-04) |
| `assessmentScores.json` | `score` | Score exceeds assessment total | Score of `25` when `totalItems` is `20` | Recorded per profiling run | Reject or flag scores exceeding the assessment total (Rule C-04) |
| `assessmentScores.json` | `studentId` | Broken reference | Student identifier does not exist in `students.json` | Recorded per profiling run | Reject or flag records with missing references (Rule C-05) |
| `assessmentScores.json` | `assessmentId` | Broken reference | Assessment identifier does not exist in `assessments.json` | Recorded per profiling run | Reject or flag records with missing references (Rule C-05) |

**Note:** The table describes the issues being checked, not confirmed findings. Rows should be retained as actual findings only when profiling detects those issues. If no issues are found for a particular check, report zero affected records or omit the issue from the findings table, depending on your required reporting format.

### 2.3 Profiling Method

The profiling script, `data_profiling.py`, reads the five JSON datasets from the verified Extraction handover and checks required fields, data types, acceptable values, and relationships between collections.

The profiling process follows these steps:

1. Read the Extraction logs and require the latest Extraction attempt to have completed successfully.
2. Verify the run-specific handover manifest, five JSON files, record counts, and SHA-256 checksums.
3. Check for missing required fields, duplicate identifiers, invalid types or values, unnecessary whitespace, and broken references.
4. Compare assessment scores with the total items of their corresponding assessments.
5. Record detected issues, sample values, affected-record counts, and associated Cleaning treatments.
6. Generate the data quality report in `data/profiling/data_quality_issues.csv`.

### 2.4 Profiling Output

The profiling report is saved as:

`data/profiling/data_quality_issues.csv`

The report contains the following columns (the CSV field `Planned Treatment` identifies the corresponding Cleaning action):

- **Table:** The source JSON file or collection containing the issue.
- **Column:** The field where the issue was identified.
- **Issue Type:** The category of the data quality issue.
- **Example:** A sample value illustrating the issue.
- **Affected Records:** The number or percentage of records affected, based on the profiling results.
- **Planned Treatment:** The cleaning action and corresponding rule reference.

The Profiling report identifies the applicable Cleaning rules for detected issues. The verified Extraction handover remains unchanged during Profiling.

## 3. Data Cleaning Rules

The Data Cleaning Stage corrects formatting issues and rejects records failing its validation rules. It processes the verified Extraction handover and saves cleaned records in `data/cleaned/` without modifying the input snapshot.

Each rejected record is counted and recorded in `data/logs/rejected_records.jsonl`. A summary of input, cleaned, and rejected records is saved in `data/logs/cleaning_logs.jsonl`.

### 3.1 Cleaning Rules

| Rule ID | Target | Condition | Action | Justification |
|---|---|---|---|---|
| C-01 | Required fields in all five files | Required field is missing, null, or blank | Reject and log the record | Prevents incomplete records from entering later processing. |
| C-02 | All files: `_id` | Duplicate identifier is detected | Keep the first occurrence and reject and log subsequent occurrences | Prevents duplicate identifiers from being included in the cleaned output. |
| C-03 | `students.grade`, `assessments.totalItems`, `assessmentScores.score` | Value is not an integer | Reject and log the record | Ensures numeric fields use the expected data type. |
| C-04 | `students.grade` | Grade is zero or negative | Reject and log the record | Prevents invalid grade-level values. |
| C-04 | `assessments.totalItems` | Total items is zero or negative | Reject and log the record | Ensures assessments have a valid positive number of items. |
| C-04 | `assessmentScores.score` | Score is negative or exceeds the assessment's total items | Reject and log the record | Prevents scores outside the defined assessment range. |
| C-05 | `students.sectionId` | Referenced section does not exist in the cleaned sections data | Reject and log the record | Prevents student records from referencing nonexistent sections. |
| C-05 | `assessments.subjectId` | Referenced subject does not exist in the cleaned subjects data | Reject and log the record | Ensures assessments are associated with existing subjects. |
| C-05 | `assessmentScores.studentId`, `assessmentScores.assessmentId` | Referenced student or assessment does not exist in the cleaned data | Reject and log the record | Prevents assessment scores from becoming orphan records. |
| S-01 | `name` fields in all five files where present | Name contains leading or trailing whitespace | Trim the whitespace | Improves consistency when comparing or matching names. |

### 3.2 Duplicate Handling

When duplicate `_id` values are found in the same file, the pipeline retains the first occurrence and rejects subsequent occurrences. Every rejected duplicate is logged. The pipeline does not assume that a record is more accurate simply because it appears later in the file.

### 3.3 Missing and Invalid Values

Records with missing required fields are rejected rather than silently filled with default values. Invalid numeric types and values are also rejected and logged. The pipeline does not invent missing student, subject, section, assessment, or score information.

### 3.4 Orphan Records

The pipeline checks the relationships between students and sections, assessments and subjects, and assessment scores and their related students and assessments. Records with unresolved references are rejected and logged so they can be reviewed against the source data.

### 3.5 Logging and Output

The cleaned files are written to `data/cleaned/`, while rejected-record details are written to `data/logs/rejected_records.jsonl`. The cleaning summary records the number of input records, cleaned records, and rejected records for each file.

This process ensures rejected records are logged and that the verified Extraction snapshot remains available for investigation or reprocessing.

## 4. Standardization and Data Type Rules

### 4.1 Purpose

Standardization and data type rules ensure that extracted EduLite academic data follows consistent formats and valid data types before being used in further transformation and analysis. The cleaning process applies these rules to five collections: sections, subjects, students, assessments, and assessment scores.

The rules help identify missing values, duplicate identifiers, invalid numeric values, and references to records that do not exist. Records that fail validation are excluded from the cleaned output and recorded in the rejection log.

### 4.2 Data Types

The following table defines the expected data types and validation rules for the important fields in the EduLite ETL pipeline.

| Column | Collection | Expected Data Type | Validation Rule |
|---|---|---|---|
| `_id` | All collections | MongoDB identifier | Must be present and non-missing. Duplicate IDs are rejected, and the first occurrence is retained. |
| `name` | Sections, Subjects, Students, Assessments | String | Leading and trailing whitespace is removed. The value must not be missing or empty after trimming. |
| `grade` | Students | Integer | Must be an integer greater than zero. |
| `sectionId` | Students | MongoDB identifier | Must reference an existing section in the cleaned data. |
| `subjectId` | Assessments | MongoDB identifier | Must reference an existing subject in the cleaned data. |
| `totalItems` | Assessments | Integer | Must be an integer greater than zero. |
| `studentId` | Assessment Scores | MongoDB identifier | Must reference an existing student in the cleaned data. |
| `assessmentId` | Assessment Scores | MongoDB identifier | Must reference an existing assessment in the cleaned data. |
| `score` | Assessment Scores | Integer | Must be an integer greater than or equal to zero and must not exceed the assessment's `totalItems`. |

Cleaning validates numeric fields without converting numeric strings or decimals to integers. A value must already be a valid integer to pass the numeric validation rule.

### 4.3 Standard Formats

#### Text Standardization

The cleaning process applies Rule S-01 to the `name` field in all four applicable collections. It removes unnecessary whitespace from the beginning and end of a name while preserving its original capitalization and spelling.

For example, `"  Mathematics  "` becomes `"Mathematics"`. The script does not convert names to uppercase or title case.

#### Numeric Standardization

The `grade`, `totalItems`, and `score` fields are checked to ensure that they contain valid integer values.

- `grade` must be greater than zero.
- `totalItems` must be greater than zero.
- `score` must not be negative.
- `score` must not exceed the corresponding assessment's `totalItems`.

Cleaning does not round these integer fields. Grade calculations use the rounding rules defined in Transformation, including half-up rounding for completed Final Grades.

#### Identifier Standardization

MongoDB identifiers and their related reference fields are preserved using MongoDB-compatible JSON serialization. The cleaning process compares their string representations to determine whether related records exist.

The identifiers are not converted to UUIDs or another identifier format by the current cleaning script.

### 4.4 Reference Values and Codes

The current pipeline does not contain currency, measurement units, country codes, or gender fields. Therefore, standardization mappings for these values are not applicable to the current extraction scope.

Instead, the cleaning process validates relationships between collections using Rule C-05.

| Collection | Reference Field | Referenced Collection | Validation |
|---|---|---|---|
| Students | `sectionId` | Sections | The referenced section must exist in the cleaned sections data. |
| Assessments | `subjectId` | Subjects | The referenced subject must exist in the cleaned subjects data. |
| Assessment Scores | `studentId` | Students | The referenced student must exist in the cleaned students data. |
| Assessment Scores | `assessmentId` | Assessments | The referenced assessment must exist in the cleaned assessments data. |

Records with missing or unmatched references are rejected from the cleaned output and recorded in `data/logs/rejected_records.jsonl`.

### 4.5 Handling Conversion and Validation Failures

The cleaning process uses validation rather than automatic data type conversion. If a value does not satisfy the required format or validation rule, the affected record is excluded from the cleaned output.

The following rules are applied:

| Rule ID | Validation Rule | Action |
|---|---|---|
| C-01 | Required values are missing or empty. | Reject the record and log the reason. |
| C-02 | A duplicate `_id` is found. | Reject the duplicate record while retaining the first occurrence. |
| C-03 | A numeric field does not contain a valid integer. | Reject the record and log the invalid field. |
| C-04 | A numeric value violates its permitted range. | Reject the record and log the reason. |
| C-05 | A reference does not match an existing parent record. | Reject the record and log the unmatched reference. |
| S-01 | A name contains leading or trailing whitespace. | Trim the whitespace before validating and saving the record. |

Rejected records are recorded in `data/logs/rejected_records.jsonl`. The log includes the collection name, record index, record identifier, rejection reasons, timestamp, and rejection action. The cleaning process saves accepted records as separate JSON files in `data/cleaned/`, leaving the raw extraction files separate.

### 4.6 Output and Logging

After cleaning and validation, the pipeline generates cleaned JSON files for the five collections in the `data/cleaned/` directory. It also records the cleaning run ID, start and end timestamps, execution status, input counts, cleaned counts, and rejected counts in `data/logs/cleaning_logs.jsonl`.

These outputs provide a record of the cleaning process and help identify how many records were retained or rejected during each run.


## 5. Business Transformation Rules

The Business Transformation Rules define how cleaned student, subject, assessment, and assessment-score data are converted into business-ready student performance records. These rules include joining related records, grouping assessments by category, calculating percentages and weighted scores, and checking assessment completeness based on the EduLITE grading rules.

### 5.1 Business Transformation Rules

| Rule ID | Input Columns | Logic / Formula | Output Column | Business Reason |
|---|---|---|---|---|
| B-01 | `students._id`, `students.sectionId`, `students.grade`, `sections._id` | Match each student's `sectionId` with the corresponding section record. | Student-section relationship | Identifies the section and grade level associated with each student. |
| B-02 | `students._id`, `subjects._id`, `assessments.subjectId` | Match assessments to their corresponding subjects and organize results by student and subject. | Student-subject assessment records | Ensures assessment results are associated with the correct student and subject. |
| B-03 | `assessments.classSections`, `students.grade`, `students.sectionId` | If `classSections` is empty or null, treat the assessment as subject-wide. Otherwise, include it only when the student's grade and section match an assigned class section. | Applicable assessments | Ensures students are evaluated only using assessments intended for their class or section. |
| B-04 | `assessmentScores.studentId`, `assessmentScores.assessmentId`, `assessmentScores.score` | Match scores using the combination of `studentId` and `assessmentId`. A missing score record or blank score marks the assessment and its term grade as `INCOMPLETE` rather than defaulting to zero. | Student assessment score lookup | Connects each student's score to the correct assessment without fabricating zero scores for missing records. |
| B-05 | `assessments.category`, `assessmentScores.score`, `assessments.totalItems` | Group all applicable assessments with the category `written_work`. Add their scores and HPS, then calculate `(Total WW Score / Total WW HPS) * 100`. | Written Work Percentage | Calculates the student's overall Written Work performance, supporting multiple assessments. |
| B-06 | `assessments.category`, `assessmentScores.score`, `assessments.totalItems` | Group all applicable assessments with the category `performance_task`. Add their scores and HPS, then calculate `(Total PT Score / Total PT HPS) * 100`. | Performance Task Percentage | Calculates the student's overall Performance Task performance, supporting multiple assessments. |
| B-07 | `assessments.category`, `assessments.sequence`, `assessmentScores.score`, `assessments.totalItems` | Identify the Summative Test assessments using sequence numbers 1 and 2. Calculate each percentage separately: `(Assessment Score / HPS) * 100`. | ST1 Percentage, ST2 Percentage | Calculates the two Summative Test results separately according to their sequence numbers. |
| B-08 | `assessments.category`, `assessments.sequence`, `assessmentScores.score`, `assessments.totalItems` | Identify the Term Examination using sequence number 1. Calculate `(Term Exam Score / HPS) * 100`. | Term Examination Percentage | Calculates the student's Term Examination performance. |
| B-09 | Written Work Percentage, Performance Task Percentage, ST1 Percentage, ST2 Percentage, Term Examination Percentage | Multiply Written Work by 20%, Performance Task by 50%, and the Summative component by 30%. The Summative component is calculated as `(ST1 * 0.30) + (ST2 * 0.30) + (Term Exam * 0.40)`. | Weighted Assessment Scores | Applies the prescribed EduLITE grading weights to each assessment category. |
| B-10 | Weighted Written Work, Weighted Performance Task, Weighted Summative Component | Add the three weighted scores: `WW Weighted + PT Weighted + Summative Weighted`. | Initial Grade | Produces the student's initial grade for a specific subject and academic term. |
| B-11 | `assessments.term`, `assessments.subjectId`, `students._id` | Organize the assessment results by student, subject, and academic term (1, 2, and 3). | Student-Subject-Term Records | Keeps student performance results organized according to the academic grading period. |
| B-12 | Required assessment records and calculated components | Check whether the required assessment components and learner scores are complete. Require one ST1, one ST2, and one Term Examination, and mark the term `INCOMPLETE` when a required summative assessment is missing, duplicated, or any applicable assessment has a missing/blank score. | Term Grade Status | Identifies incomplete term-grade results requiring manual review before loading. |

### 5.2 Filtering and Conditional Logic

The transformation process also applies conditions to determine which records are included in the computation.

| Rule ID | Input Columns | Logic | Output | Business Reason |
|---|---|---|---|---|
| B-13 | `assessments.term` | Process assessment records according to their academic term. | Term-specific results | Prevents assessments from different terms from being combined. |
| B-14 | `assessments.category` | Use the `category` field to identify Written Work, Performance Task, Summative Test, and Term Examination. The legacy `type` field is not used for category identification. | Categorized assessment records | Ensures assessments follow the current EduLITE assessment classification. |
| B-15 | `assessments.sequence` | For Summative Tests, identify sequence 1 as ST1 and sequence 2 as ST2. For Term Examination, identify sequence 1. | Sequence-specific assessment records | Ensures the correct assessment is used in each grading component. |

### 5.3 Output of Business Transformation

The Transformation Stage generates the following files:

| Output File | Description |
|---|---|
| `student_subject_results.json` | Contains one record per student-subject pair, with three nested term results, Final Grade, and Final Grade status. |
| `term_grade_results.json` | Contains one record per student-subject-term combination, nested grading components, Initial Grade, optional transmuted Term Grade, and statuses; this is the primary Load input. |
| `excluded_records.json` | Contains records identified as excluded or not fully processable during transformation. |

The generated files are saved in the `data/transformed/` directory.

### 5.4 Dimensional Modeling

Dimensional modeling belongs to Loading. Transformation produces JSON records rather than relational fact or dimension tables; it does not generate surrogate keys or apply Slowly Changing Dimension techniques.

### 5.5 Additional Grading and Exclusion Rules

The following rules govern grade availability, transmutation, and exclusions:

1. **Missing Written Work or Performance Task assessments:** A category with no created applicable assessments is marked `NOT_APPLICABLE`, contributes zero to the Initial Grade, and does not redistribute its fixed weight. A missing required Summative assessment leaves the term incomplete.
2. **Missing or blank assessment scores:** When an applicable assessment exists but the learner has no recorded score (or the score was blank/rejected during Data Cleaning), the score is not defaulted to zero. The affected assessment component and term grade are marked `INCOMPLETE` (`initial_grade` and `term_grade` remain `null`), which triggers a `MANUAL_REVIEW` hold in Transformation Acceptance and Loading.
3. **Transmutation:** When `config/transmutation_table.json` supplies an official matching range, the Initial Grade is converted into a Term Grade. Otherwise, a computed Initial Grade has a `null` Term Grade with `AWAITING_TRANSMUTATION` status.
4. **Final Grade:** The Final Grade is the average of all three transmuted Term Grades, rounded to a whole number using half-up rounding. Missing Term Grades leave the Final Grade pending (`INCOMPLETE` or `AWAITING_TRANSMUTATION`).
5. **Business exclusions:** Assessment applicability rules determine included assessments. Cancellation and other business-status exclusion fields are not part of the grading contract.





## 6. Transformed Data Contract and Naming Convention

The Transformed Data Contract defines the JSON structures and names produced by Transformation. Transformation Acceptance preserves approved snapshots for the **SQLite reporting database** used by Loading.

### 6.1 Required Output Schema

The Transformation Stage generates three JSON output files. Each file serves a specific purpose in organizing student performance results and identifying records that require attention.

#### 6.1.1 Student Subject Results
**Output File:** `student_subject_results.json`

**Description:** Contains one student-subject result with a nested `terms` array of three term-level records and the corresponding Final Grade status. Loading uses this file for student-subject reconciliation, not as a separate target table.

| Column Name | Data Type | Nullability | Description |
|---|---|---|---|
| `student_id` | String | Required | Student identifier. |
| `student_name` | String | Nullable | Student name available from the cleaned record. |
| `grade_level` | Integer | Required | Positive student grade level. |
| `section_id` | String | Required | Identifies the student's validated section. |
| `section_name` | String | Nullable | Section name when available. |
| `subject_id` | String | Required | Subject identifier. |
| `subject_name` | String | Nullable | Subject name when available. |
| `terms` | Array of Objects | Required | Three term results for terms 1, 2, and 3; each contains the term fields and nested `components` described below. |
| `final_grade` | Integer | Nullable | Average of the three transmuted Term Grades, rounded half-up when all are available. |
| `final_grade_status` | String | Required | `COMPLETE`, `INCOMPLETE`, or `AWAITING_TRANSMUTATION`. |

#### 6.1.2 Term Grade Results
**Output File:** `term_grade_results.json`

**Description:** Contains student-subject-term results used as the **primary Load input**. Loading maps nested, already-calculated grading percentages into flat columns of `fact_term_grades` without recalculating grades.

| Column Name | Data Type | Nullability | Description |
|---|---|---|---|
| `student_id` | String | Required | Student identifier; part of the fact match key. |
| `student_name` | String | Nullable | Student name. |
| `grade_level` | Integer | Required | Positive student grade level. |
| `section_id` | String | Required | Section identifier and foreign-key reference. |
| `section_name` | String | Nullable | Section name. |
| `subject_id` | String | Required | Subject identifier; part of the fact match key. |
| `subject_name` | String | Nullable | Subject name. |
| `term` | Integer | Required | Academic term, 1–3; part of the fact match key. |
| `assessment_count` | Integer | Required | Number of applicable assessments for this term. |
| `status` | String | Required | `COMPLETE` or `INCOMPLETE` assessment-computation status. |
| `components` | Object | Required | Nested `written_work`, `performance_task`, and `summative_test` component results. |
| `components.written_work.percentage` | Number | Nullable | Computed WW percentage, mapped to `fact_term_grades.written_work_percentage`. |
| `components.performance_task.percentage` | Number | Nullable | Computed PT percentage, mapped to `fact_term_grades.performance_task_percentage`. |
| `components.summative_test.component_percentage` | Number | Nullable | Computed Summative percentage, mapped to `fact_term_grades.summative_test_percentage`. |
| `components.summative_test.st1`, `.st2`, `.term_exam` | Objects | Required | Separate Summative assessment calculations and statuses. |
| `effective_weights` | Object | Required | Fixed component weights used for an available Initial Grade. |
| `initial_grade` | Number | Nullable | Weighted Initial Grade, 0–100, when term computation is complete. |
| `term_grade` | Integer | Nullable | Official transmuted Term Grade, 0–100, when available. |
| `term_grade_status` | String | Required | `COMPLETE`, `INCOMPLETE`, or `AWAITING_TRANSMUTATION`. |

The nested `components` object also records component statuses, weighted scores, and the fixed WW/PT/Summative weights. Loading preserves available grade values; publishing a batch with nullable Term Grades is subject to the applicable review rules.

#### 6.1.3 Excluded Records
**Output File:** `excluded_records.json`

**Description:** Records students, subjects, or student-subject combinations excluded during Transformation. These are not Load-stage rejected rows.

| Column Name | Data Type | Nullability | Description |
|---|---|---|---|
| `record_type` | String | Required | Type of excluded record, such as `student`, `subject`, or `student_subject`. |
| `student_id` | String | Nullable | Student identifier, when available. |
| `subject_id` | String | Nullable | Subject identifier, when available. |
| `reason` | String | Required | Explanation for exclusion. |

The file is checked during Loading for required exclusion reasons but its records are not inserted into the grade fact table.

### 6.2 Naming Convention

The Transformation Stage follows consistent naming conventions to make the generated data easier to understand, maintain, and load into the destination database.

| Naming Element | Convention | Example |
|---|---|---|
| Output files | Lowercase snake_case | `student_subject_results.json` |
| Column names | Lowercase snake_case | `student_id`, `subject_id` |
| Identifier columns | Use the `_id` suffix | `student_id`, `subject_id` |
| Percentage fields | Use `percentage` within nested components; Loading uses flattened `_percentage` columns. | `components.written_work.percentage` → `written_work_percentage` |
| Weighted score fields | Use `weighted_score` in component objects. | `components.written_work.weighted_score` |
| Grade columns | Use the `_grade` suffix | `initial_grade`, `term_grade` |
| Academic term | Use `term` | `term` |

Transformation generates JSON outputs rather than dimension or fact tables. Prefixes such as `dim_` and `fact_` belong to the downstream SQLite schema, not to Transformation JSON filenames.

## 6.3 Source-to-Target Mapping

The following table describes how the original cleaned data is used to produce the transformed output fields.

| Source Column | Target Column | Source Type | Target Type | Transformation Applied |
|---|---|---|---|---|
| `students._id` | `student_id` | ObjectId | String | Convert MongoDB ObjectId to string. |
| `subjects._id` | `subject_id` | ObjectId | String | Convert MongoDB ObjectId to string. |
| `assessments.term` | `term` | Number | Integer | Preserve the academic term when organizing results. |
| `assessments.category` | Assessment category | String | String | Group assessments according to their category. |
| `assessments.sequence` | Assessment sequence | Number | Integer | Identify ST1, ST2, and Term Examination using their sequence numbers. |
| `assessmentScores.studentId` | Student assessment relationship | ObjectId | String | Match the assessment score to the corresponding student. |
| `assessmentScores.assessmentId` | Assessment relationship | ObjectId | String | Match the score to the corresponding assessment. |
| `assessmentScores.score` | Assessment score | Number | Number | Use the matched student score in the category calculations. |
| `assessments.totalItems` | HPS | Number | Number | Use the assessment's highest possible score as the calculation denominator. |
| Assessment scores and HPS | `components.written_work.percentage` | Number | Number | Aggregate applicable Written Work scores and HPS; Loading maps this to `written_work_percentage`. |
| Assessment scores and HPS | `components.performance_task.percentage` | Number | Number | Aggregate applicable Performance Task scores and HPS; Loading maps this to `performance_task_percentage`. |
| Assessment score and HPS for ST1 | `components.summative_test.st1.percentage` | Number | Number | Calculate the ST1 percentage separately. |
| Assessment score and HPS for ST2 | `components.summative_test.st2.percentage` | Number | Number | Calculate the ST2 percentage separately. |
| Assessment score and HPS for Term Examination | `components.summative_test.term_exam.percentage` | Number | Number | Calculate the Term Examination percentage separately. |
| Assessment percentages | `components.*.weighted_score` and `effective_weights` | Number | Number / Object | Apply the fixed category weights of 20%, 50%, and 30%, without redistribution. |
| Nested weighted scores | `initial_grade` | Number | Number / Null | Sum weighted components when term requirements are complete. |

### 6.4 Schema Consistency

The Transformation Stage relies on the cleaned data generated by the Cleaning Stage. It expects the required student, subject, assessment, and assessment-score fields to retain their expected names and data structures.

The following rules are established to maintain schema consistency:

1. **Required Fields:** Required fields used in calculations and record matching must be available. Missing or invalid data should be handled by the Cleaning Stage or identified during transformation.
2. **Data Types:** Identifiers must be converted into strings for consistent representation in the JSON output. Academic terms and sequence numbers must retain their expected numeric values.
3. **Assessment Categories:** The transformation process uses the `category` field to identify Written Work, Performance Task, Summative Test, and Term Examination. The legacy `type` field is not used for category identification.
4. **Unexpected Fields:** Additional fields that are not required by the transformation process are not used in the calculations.
5. **Missing or Changed Fields:** If an expected field is renamed, removed, or changes its data type, the transformation process may fail or produce incomplete results. Such changes must be reviewed and the transformation code updated when necessary.

### 6.5 Keys and Relationships

The transformed records retain student and subject identifiers to preserve traceability to the original EduLITE data.

| Key | Description |
|---|---|
| `student_id` | Identifies the student associated with the performance result. |
| `subject_id` | Identifies the subject associated with the performance result. |
| `term` | Identifies the academic term associated with the result. |

A logical composite key consisting of `student_id`, `subject_id`, and `term` can identify a student's result for a particular subject and academic term.

Transformation does not generate surrogate keys or enforce relational constraints because its outputs are JSON files. Loading enforces composite fact keys and dimension foreign keys in SQLite.

### 6.6 Data Contract for the Load Stage

Transformation Acceptance preserves all three JSON outputs in `data/handover/approved/<transformation_run_id>/outputs/` and publishes an approved manifest at `data/handover/approved/<transformation_run_id>.json`. Loading verifies the approved handover before reading the files.

Loading uses `term_grade_results.json` as its primary input, `student_subject_results.json` for student-subject reconciliation, and exclusion reasons from `excluded_records.json`. Transformation exclusions are not counted as Loading rejections.

Transformation prepares student performance results for reporting. Loading maps nested percentages into SQLite `fact_term_grades` records and maintains related dimension tables without repeating calculations.

## 7. Transformation Validation and Data Quality Checks

Transformation Validation verifies that EduLITE academic results are accurate, complete, and consistent before Transformation Acceptance considers them for SQLite Loading.

This stage checks the generated student-subject results, term grade records, and excluded records to identify missing values, duplicate results, invalid references, incorrect calculations, and violations of the grading rules.

The validation process also verifies that the computed assessment percentages, weighted scores, Initial Grades, available transmuted Term Grades, and Final Grades follow the prescribed grading computation rules.

Validation results are classified as critical errors or non-critical warnings. Critical failures prevent the validation process from completing successfully, while non-critical warnings are recorded for review without automatically stopping the pipeline.

### 7.1 Validation Checks

The Transformation Validation Stage performs the following checks to ensure the accuracy and consistency of transformed data.

| Check Name | Target | Purpose | Validation Criteria | Severity |
|---|---|---|---|---|
| Output File Check | `student_subject_results.json`, `term_grade_results.json`, `excluded_records.json` | Ensure the required transformation outputs are available. | All three files must exist, be readable, and contain valid JSON arrays. | Critical |
| Required Field Check | `term_grade_results.json` | Ensure essential identifiers and academic term information are available. | `student_id`, `subject_id`, and `term` must not be null or empty. | Critical |
| Key Uniqueness Check | `term_grade_results.json` | Prevent duplicate student-subject-term results. | Each combination of `student_id`, `subject_id`, and `term` must be unique. | Critical |
| Student Referential Integrity | Student identifiers in transformed outputs | Ensure transformed results reference existing students. | Student IDs must match records in cleaned `students.json`. | Critical |
| Subject Referential Integrity | Subject identifiers in transformed outputs | Ensure transformed results reference existing subjects. | Subject IDs must match records in cleaned `subjects.json`. | Critical |
| Term Validity Check | `term_grade_results.json` | Ensure valid academic terms are used. | Term values must be integers from 1 to 3. | Critical |
| Data Type Check | Identifiers, terms, and grade values | Ensure transformed data follows expected data types. | Identifiers must be strings, term values must be integers, and grade values must be numeric or null when incomplete. | Critical |
| Percentage Range Check | Assessment percentage fields | Prevent invalid percentage values. | Calculated percentages must be between 0 and 100. | Critical |
| Initial Grade Check | `term_grade_results.json` | Verify the fixed grading weights and Initial Grade calculations. | Weighted component scores must follow the 20% Written Work, 50% Performance Task, and 30% Summative rules. Initial Grade must equal the sum of the weighted component scores. | Critical |
| Assessment Calculation Check | Nested assessment components | Verify assessment percentages and Summative component calculations. | Written Work and Performance Task percentages must be calculated using total earned scores divided by total HPS. ST1, ST2, and Term Exam must use the 30%/30%/40% distribution within the Summative component. | Critical |
| Term Grade Transmutation Check | `term_grade_results.json.term_grade` | Verify official Term Grade conversion. | Available Term Grades must match the configured transmutation table. | Critical |
| Pending Transmutation Warning | `term_grade_results.json.term_grade_status` | Identify Initial Grades awaiting official conversion. | Records with available Initial Grades but missing official Term Grades are reported as pending transmutation. | Non-critical |
| Final Grade Check | `student_subject_results.json.final_grade` | Verify Final Grade calculations. | When all three transmuted Term Grades are available, Final Grade must equal their average rounded to the nearest whole number. | Critical |
| Pending Final Grade Warning | `student_subject_results.json.final_grade_status` | Identify student-subject results without completed Final Grades. | Missing Final Grades caused by incomplete terms or unavailable transmutation results are reported for review. | Non-critical |
| Excluded Record Check | `excluded_records.json` | Ensure excluded records are documented. | Each excluded record must contain a valid reason for exclusion. | Non-critical |

The validation process checks the structure and mathematical consistency of the generated outputs.

Assessment matching and sequence handling are primarily performed during the Transformation Stage. This includes selecting applicable assessments by subject and term, checking student and assessment ownership, identifying duplicate assessment sequences, and determining whether the required ST1, ST2, and Term Examination assessments are available.

The Transformation Validation Stage then checks the resulting assessment calculations and grading outputs.

#### Grading Computation Rules

The following grading rules are used during transformation and checked against the generated results.

**Written Works — 20%**

Written Work Percentage = (Total Written Work Scores / Total Written Work HPS) × 100

Written Work Weighted Score = Written Work Percentage × 0.20

Only assessments that were actually created and are applicable to the learner are included.

**Performance Tasks — 50%**

Performance Task Percentage = (Total Performance Task Scores / Total Performance Task HPS) × 100

Performance Task Weighted Score = Performance Task Percentage × 0.50

Only applicable, created assessments are included.

**Summative Tests and Term Examination — 30%**

ST1 Percentage = (ST1 Score / ST1 HPS) × 100

ST2 Percentage = (ST2 Score / ST2 HPS) × 100

Term Exam Percentage = (Term Exam Score / Term Exam HPS) × 100

Summative Component Percentage = (ST1 Percentage × 0.30) + (ST2 Percentage × 0.30) + (Term Exam Percentage × 0.40)

Summative Weighted Score = Summative Component Percentage × 0.30

**Initial Grade**

Initial Grade = Written Work Weighted Score + Performance Task Weighted Score + Summative Weighted Score

The calculation uses fixed component weights without redistributing weights between categories.

When no Written Work or Performance Task assessments exist, that category contributes zero to the Initial Grade without redistributing its weight.

If an assessment was created but the learner has no recorded score or the score is blank, that assessment component and its term grade are marked `INCOMPLETE` (`initial_grade` and `term_grade` remain `null`, never defaulted to zero). Incomplete term results trigger a `MANUAL_REVIEW` hold in Transformation Acceptance and Loading until reviewed and approved.

**Term Grade**

Term Grade = Initial Grade converted using the prescribed transmutation table.

Transformation reads configured transmutation ranges from `config/transmutation_table.json`.

If the official table is unavailable or an Initial Grade does not match a configured range, the Term Grade remains pending rather than using an assumed conversion.

**Final Grade**

Final Grade = ROUND((Term 1 Grade + Term 2 Grade + Term 3 Grade) / 3)

The Final Grade uses the three transmuted Term Grades, not the original Initial Grades.

Final Grades use half-up rounding to produce a whole number.

### 7.2 Record Reconciliation

Record reconciliation verifies that the student-subject-term combinations and assessment calculations processed during transformation are properly accounted for.

Because the Transformation Stage performs record matching, filtering, and aggregation, the number of output records is not expected to equal the number of source assessment or score records.

The Transformation Stage generates term-level results for three academic terms for each valid student-subject combination.

The following reconciliation principles are applied:

| Reconciliation Target | Validation Rule | Purpose |
|---|---|---|
| Student Records | Identify students with assigned subjects and record students excluded because they have no assigned subjects. | Support traceability of student processing. |
| Subject Records | Match assigned subject identifiers to cleaned subject records and document invalid subject assignments. | Maintain correct student-subject relationships. |
| Student-Subject-Term Combinations | Account for generated term results and combinations rejected before term processing. | Reconcile transformation processing counts. |
| Written Work Assessments | Calculate category scores and HPS using applicable assessments that were actually created. | Prevent incorrect score aggregation. |
| Performance Task Assessments | Calculate category scores and HPS using applicable assessments that were actually created. | Maintain correct category calculations. |
| Summative Assessments | Process ST1, ST2, and Term Examination using their required sequence and component weights. | Maintain accurate Summative calculations. |
| Excluded Records | Record excluded records and their corresponding reasons. | Support investigation and traceability. |
| Generated Outputs | Verify the existence and expected structure of the transformed JSON files. | Ensure output availability for validation and loading. |

The Transformation reconciliation rule is:

**Student-Subject-Term Combinations Considered = Term Results Generated + Combinations Rejected**

The number of considered combinations is based on the three academic terms for each assigned student-subject combination that enters processing.

Incomplete term results are still generated outputs and are not automatically counted as rejected combinations.

Students without assigned subjects are documented separately as excluded records and do not contribute to the counted student-subject-term combinations.

For assessment aggregation, the validation process checks the score and HPS values represented in the generated grading components rather than assuming that source assessment record counts must equal output record counts.

This approach supports reconciliation of transformed results while accounting for the pipeline's aggregation and filtering operations.

### 7.3 Severity and Validation Handling

Validation checks are classified according to their potential effect on the reliability of the transformed data.

**Critical Errors**

Critical errors indicate that the generated data may be incorrect or unsuitable for loading.

Examples include:

- Missing required identifiers.
- Duplicate student-subject-term results.
- Invalid student or subject references.
- Invalid term values or data types.
- Assessment percentages outside the allowed range.
- Incorrect grading weights or calculations.
- Incorrect available Term Grade transmutation values.
- Incorrect calculated Final Grades.
- Missing or unreadable required output files.

If one or more critical validation checks fail, the overall validation status is set to `FAILED`.

The validation flow raises an exception to prevent the validation stage from completing successfully. The Load Stage should not proceed until the critical issues are resolved.

**Non-Critical Warnings**

Non-critical warnings identify issues that require review but do not automatically stop the validation flow.

Examples include:

- Initial Grades awaiting official transmutation.
- Student-subject results without completed Final Grades.
- Excluded transformation records without properly documented reasons.

If non-critical checks fail and no critical failures are detected, the overall validation status becomes `WARNING`.

The warnings are recorded in the validation log for investigation.

**Overall Validation Status**

| Status | Meaning | Handling |
|---|---|---|
| `SUCCESS` | All performed validation checks passed. | The validation stage completes successfully. |
| `WARNING` | No critical failures occurred, but non-critical issues remain. | The validation stage completes and records warnings for review. |
| `FAILED` | One or more critical validation checks failed. | The validation stage raises an error, and loading should be blocked until issues are resolved. |

A `WARNING` status does not mean that all official grades have been calculated.

It indicates that the performed critical validation checks passed while some grading results or supporting information remain incomplete.

### 7.4 Validation Output

The Transformation Validation Stage generates an execution log containing the results of its data quality checks.

**Output File:** `data/logs/transformation_validation_logs.jsonl`

The file uses JSON Lines format, where each validation execution produces a separate log entry.

Each entry contains the following information:

| Log Field | Description |
|---|---|
| `validation_timestamp` | Date and time when validation was performed. |
| `overall_status` | Overall validation result: SUCCESS, WARNING, or FAILED. |
| `checks_total` | Total number of validation checks performed. |
| `checks_passed` | Number of checks that passed. |
| `checks_failed` | Number of checks that failed. |
| `critical_failures` | Number of failed critical checks. |
| `non_critical_failures` | Number of non-critical warning checks. |
| `term_result_count` | Number of term-level result records checked. |
| `student_subject_result_count` | Number of student-subject result records checked. |
| `excluded_record_count` | Number of excluded transformation records. |
| `validation_results` | Detailed information about each validation check, including its name, target, purpose, severity, status, and details. |

The validation log provides traceability by recording which checks passed or failed and identifying issues that require correction or review.

The script also displays a validation summary in the terminal, including the overall status, passed and failed checks, critical failures, and warnings.

### 7.5 Validation Outcome

After transformation validation, the generated JSON files should contain consistent student and subject identifiers, valid academic terms, unique student-subject-term results, valid assessment percentages, and correctly calculated grading components and Initial Grades.

When the official transmutation table is available, completed Term Grades must match the prescribed conversion ranges.

Completed Final Grades must equal the average of the three transmuted Term Grades, rounded to the nearest whole number.

The validation process must identify and report discrepancies in data structure, references, grading calculations, and generated outputs.

The overall validation result is classified as `SUCCESS`, `WARNING`, or `FAILED`.

Critical validation failures prevent the validation stage from completing successfully and should block the Load Stage until the identified issues are corrected.

Non-critical warnings, including pending transmutation and incomplete Final Grades, are documented for review without automatically stopping validation.

The validation outcome provides traceable evidence of grading consistency and incomplete results for controlled Transformation Acceptance and SQLite Loading.

## 8. Transformation Metadata and Log Specification

The EduLite Assessment Analytics ETL Pipeline records transformation metadata to monitor, trace, and audit each transformation batch run. The metadata captures the relationship between the extraction and transformation stages, batch information, processing counts, applied transformation rules, validation results, and execution details. These records are stored in `transformation_logs.jsonl`, with each line representing one transformation run.

### 8.1 Transformation Metadata Specification

The following table describes the metadata fields recorded during the Transformation Stage, including their purpose and example values.

| Field | Purpose | Example Value |
|---|---|---|
| `run_id` | Unique identifier assigned to each transformation run. | `TRN_20261030_233929_f7316a0a` |
| `parent_run_id` | References the Extraction run associated with the Transformation batch. | `EXT_YYYYMMDD_HHMMSS_microseconds_suffix` |
| `batch_id` | Unique identifier assigned to the transformation batch. | `BATCH_95DFB474574E` |
| `batch_window` | Records the date range covered by the data being processed. | `2026-08-05 to 2026-10-23` |
| `table_name` | Identifies the source files used and the output files generated during transformation. | `students.json`, `assessments.json`, `student_subject_results.json` |
| `start_time` | Records the date and time when the transformation process begins. | `2026-10-30T23:39:29.656741+00:00` |
| `end_time` | Records the date and time when the transformation process finishes. | `2026-10-30T23:39:29.707452+00:00` |
| `status` | Indicates the overall result of the transformation run. | `WARNING` |
| `records_read` | Records the number of student-subject-term combinations processed by the transformation. | `144` |
| `records_output` | Records the number of transformed term result records generated. | `144` |
| `records_rejected` | Records the number of combinations excluded from transformation because of missing required identifiers. | `0` |
| `rules_applied` | Tracks the number of times each transformation rule is applied or a calculation is performed. | `missing_score_marked_incomplete: 5` |
| `validation_results` | Records the validation status, number of checks passed or failed, and individual validation results. | `SUCCESS`, 6 checks passed, 0 checks failed |
| `error_message` | Stores the description of an error if the transformation process encounters a problem. | `null` |
| `error_code` | Stores an identifier for the error encountered, if applicable. | `null` |
| `duration_seconds` | Records the total time required to complete the transformation process in seconds. | `0.05` |
| `code_version` | Identifies the version of the Transformation calculations used for the batch. | `2.0.0` |

**Note:** The `rules_applied` field records rule application or calculation counts. These counts are not included in the reconciliation equation because a record can be affected by multiple rules while remaining part of the transformed output.

Transformation defines `records_read` as the number of student-subject-term combinations processed, not the total number of raw source records. `records_rejected` counts combinations skipped because of missing required identifiers, not records rejected by Cleaning.

### 8.2 Transformation Log Specification

The transformation metadata is stored in the `data/logs/transformation_logs.jsonl` file. Each transformation run produces a JSON log entry containing its metadata and execution results.

The log follows this structure:

```json
{
  "run_id": "TRN_20261030_233929_f7316a0a",
  "parent_run_id": "EXT_20261029_093500_123456_a1b2c3",
  "batch_id": "BATCH_95DFB474574E",
  "batch_window": {
    "start_date": "2026-08-05",
    "end_date": "2026-10-23"
  },
  "table_name": {
    "source": [
      "sections.json",
      "subjects.json",
      "students.json",
      "assessments.json",
      "assessmentScores.json"
    ],
    "output": [
      "student_subject_results.json",
      "term_grade_results.json",
      "excluded_records.json"
    ]
  },
  "start_time": "2026-10-30T23:39:29.656741+00:00",
  "end_time": "2026-10-30T23:39:29.707452+00:00",
  "status": "WARNING",
  "records_read": 144,
  "records_output": 144,
  "records_rejected": 0,
  "rules_applied": {
    "missing_score_marked_incomplete": 5,
    "category_percentage_calculation": 10,
    "written_work_weighted_calculation": 10
  },
  "validation_results": {
    "status": "SUCCESS",
    "checks_passed": 6,
    "checks_failed": 0,
    "checks": {
      "student_results_generated": true,
      "term_results_generated": true,
      "excluded_records_generated": true,
      "term_results_have_required_fields": true,
      "term_result_count_reconciled": true,
      "output_files_exist": true
    },
    "incomplete_term_results": 144
  },
  "error_message": null,
  "error_code": null,
  "duration_seconds": 0.05,
  "code_version": "2.0.0"
}
```

### 8.3 Record Reconciliation

Record reconciliation is used to compare the number of records processed, generated, and rejected during transformation. The pipeline follows this equation:

$$
\text{Records Read} = \text{Records Output} + \text{Records Rejected}
$$

Based on the sample transformation log:

| Record Count | Value |
|---|---:|
| Records Read | 144 |
| Records Output | 144 |
| Records Rejected | 0 |
| **Total Accounted Records** | **144** |

The record counts are reconciled because all 144 processed combinations are accounted for in the generated output, with none rejected. Records modified by transformation rules remain included in the output count and are not treated as rejected records.

### 8.4 Use of Transformation Metadata and Logs

The transformation metadata and logs support the monitoring, troubleshooting, auditing, data lineage, and recovery of the ETL pipeline.

- **Monitoring:** The logs allow the pipeline to track each transformation run by recording its execution status, processing counts, timestamps, and duration. This helps determine whether a batch completed successfully or requires attention.

- **Troubleshooting:** The recorded validation results, applied transformation rules, and error messages help identify problems during processing. For example, the logs can be reviewed to determine whether missing assessment data affects the generation of student performance results.

- **Auditing:** The logs provide a record of each transformation run, including the code version, processing counts, and validation results. This allows previous executions to be reviewed and checked.

- **Data Lineage:** The `parent_run_id` links each transformation batch to its corresponding extraction run. Together with the source and output file names, this helps trace where the transformed data originated and which files were generated.

- **Recovery:** If a transformation run fails, its status, error information, and execution details can be reviewed to identify the cause. The pipeline can then be executed again using the available extracted and cleaned data after the problem has been corrected.

**Validation interpretation:** A Transformation batch can have `WARNING` status when some term results are incomplete or official transmutation is pending. Transformation Validation and Acceptance evaluate these conditions, and Loading applies its own warning checks. The sample log above illustrates the metadata format and is not an execution result.


## 9. Log Retention, Rejected Data, and Access

### 9.1 Log Retention Period and Justification

The EduLITE Assessment Analytics ETL Pipeline follows a **90-day file-based retention period** for operational logs, cleaning rejected-record logs, transformation quarantine files, and supporting data quality reports. This period provides sufficient time to monitor pipeline execution, investigate errors, review data quality issues, and troubleshoot problems from previous pipeline runs.

Files become eligible for archiving and deletion when their last-modified timestamps are older than 90 days. The retention process evaluates the age of each file rather than the timestamps of individual records stored within the file. Therefore, frequently updated log files may contain entries older than 90 days.

Files required for troubleshooting, auditing, or recovery should not be deleted prematurely. To address this requirement, the pipeline provides a retention hold mechanism that temporarily prevents the retention process from archiving or deleting eligible files.

The retention process operates in dry-run mode by default. Actual archiving and deletion must be explicitly initiated by the authorized pipeline developer or maintainer.

### 9.2 Storage Location of Logs

The pipeline stores operational logs and supporting records under `data/`. Each ETL stage maintains separate files for monitoring, troubleshooting, and traceability.

| Pipeline Stage | File Name | Storage Location | Purpose |
|---|---|---|---|
| Extraction | `extraction_logs.jsonl` | `data/logs/` | Records source retrieval, extraction counts, execution status, validation results, and extraction errors. |
| Cleaning | `cleaning_logs.jsonl` | `data/logs/` | Records data cleaning activities, input and cleaned record counts, rejected record counts, and cleaning status. |
| Cleaning | `rejected_records.jsonl` | `data/logs/` | Records identifiers, record indexes, and reasons for records rejected during cleaning. |
| Profiling | `profiling_logs.jsonl` | `data/logs/` | Records profiling execution, total records profiled, and identified data quality issue categories. |
| Profiling | `data_quality_issues.csv` | `data/profiling/` | Contains data quality issues, affected record counts, examples, and associated Cleaning rules. |
| Transformation | `transformation_logs.jsonl` | `data/logs/` | Records transformation execution, batch metadata, applied rules, validation results, and errors. |
| Transformation | `transformation_quarantine.jsonl` | `data/logs/` | Records transformation issues, including rejection reasons, timestamps, batch IDs, rule IDs, and record references. |
| Transformation Validation | `transformation_validation_logs.jsonl` | `data/logs/` | Records validation checks, critical failures, warnings, and overall status. |
| Transformation Acceptance | `transformation_acceptance_logs.jsonl` | `data/logs/` | Records batch decisions, review information, and handover outcomes. |
| Loading | `loading_logs.jsonl` | `data/logs/` | Records load outcomes, reconciliation, metadata, and review details. |
| Loading | `loading_rejected_records.jsonl` | `data/logs/` | Records Load-stage rejected-record references and reasons, when applicable. |
| Loading | `loading_notifications.jsonl` | `data/logs/` | Records completion, hold, and failure events; the log does not send external notifications. |
| Transformation | `excluded_records.json` | `data/transformed/` | Stores excluded transformation records and their corresponding exclusion reasons. |

Each pipeline stage maintains its own records to support traceability and help identify where an error or data quality issue occurred.

The `excluded_records.json` file is an active Transformation output and is excluded from automatic retention archiving and deletion.

Additionally, the retention configuration includes `data/logs/retention_test.jsonl`, which may be used as a temporary file when testing the retention process.

### 9.3 Quarantine and Rejected Data Management

Rejected and quarantined records are managed separately based on the ETL stage responsible for identifying the issue.

**Cleaning Rejected Records**

Records that fail cleaning validation are excluded from the cleaned output and recorded in `data/logs/rejected_records.jsonl`.

These may include records with missing required values, invalid data types, duplicate identifiers, invalid numeric values, or broken references.

Each rejection entry contains information such as the timestamp, collection name, record index, record identifier, rejection reasons, and action taken.

The cleaning process records references and rejection reasons rather than copying complete student records into the rejection log.

**Transformation Quarantine**

Records that cannot safely proceed through transformation are documented in `data/logs/transformation_quarantine.jsonl`.

Quarantine entries may be generated when the pipeline detects invalid assessment information, duplicate student-assessment scores, mismatched record ownership, or other conditions that prevent reliable grade calculations.

Each quarantine entry contains a timestamp, batch ID, rule ID, rejection reason, and record reference. Additional details may be included when necessary to explain the issue.

**Excluded Transformation Records**

Student records, assigned subjects, or student-subject combinations excluded from transformation processing are recorded in `data/transformed/excluded_records.json`.

These exclusions may result from missing student identifiers, unavailable assigned subjects, mismatched ownership, or students without assigned subjects.

Each entry includes identifying references and an explanation of why the record was excluded.

**Retention Treatment**

Cleaning rejected-record logs and transformation quarantine files are included in the 90-day file-based retention policy. They are eligible for archiving and deletion when their last-modified timestamps exceed the retention period.

The active `excluded_records.json` file is not included in automatic retention archiving and deletion.

Sensitive student information should be minimized in operational logs and quarantine entries. Record references should be used instead of complete source records whenever possible.

### 9.4 Access Permissions

Access to pipeline logs, rejected records, quarantine files, and archives is restricted through operating-system permissions and administrative controls to authorized personnel.

| Role | Read | Write | Delete |
|---|---|---|---|
| Authorized Pipeline Developer / Maintainer | Yes | Yes | Yes, following retention rules |
| Unauthorized Users | No | No | No |

The authorized pipeline developer or maintainer is responsible for reviewing logs, investigating rejected records, managing the retention process, and ensuring that files required for troubleshooting, auditing, or recovery are not deleted prematurely.

Access restrictions are defined as an operational security policy.

The current `retention_management.py` does not independently enforce user-level access permissions. Actual access control depends on the underlying operating system, file-system permissions, and administrative security settings.

### 9.5 Archiving Requirements

The retention management process archives eligible files into ZIP archives stored in `data/archive/`.

Files become eligible for archiving when their last-modified timestamps are older than the configured 90-day retention period.

When an eligible file is identified, the retention management script performs the following operations:

1. Checks whether the file exists and exceeds the retention period.
2. Creates a ZIP archive containing the original file.
3. Uses the file's relative directory path and a timestamp in the archive filename to reduce filename conflicts and identify the archived source.
4. Opens the created ZIP archive and checks its integrity.
5. Verifies that the original filename exists inside the archive.
6. Deletes the original file only after successful archive creation and verification.
7. Records the operation's result through the script's logging output.

For example, an archive may be named:

`logs_transformation_logs.jsonl_20261107_214500.zip`

If archive creation or verification fails, the original file is retained and the failure is reported.

The script uses ZIP compression to reduce storage requirements and preserve copies of eligible files before removing their originals.

Archive files remain stored in `data/archive/`; no separate automatic archive-expiration policy applies.

### 9.6 Deletion Rules and Responsible Process

The EduLITE ETL Pipeline follows controlled deletion rules to reduce the risk of accidental data loss.

**Retention Eligibility**

Files must exceed the configured 90-day retention period before becoming eligible for archiving and deletion.

The retention period is calculated using the file's last-modified timestamp. Individual JSONL log entries are not evaluated separately.

**Retention Hold**

Files needed for troubleshooting, auditing, or recovery should be protected from premature deletion.

A retention hold can be activated by creating the following file:

`data/retention_hold.txt`

While this file exists, the retention management script skips both archiving and deletion operations.

The retention hold applies to the entire retention process rather than individual files.

**Archive Verification Before Deletion**

Original files are deleted only after the corresponding ZIP archives have been successfully created and verified.

If archive creation or verification fails, the original file remains unchanged.

**Protection of Active Data**

Active raw, cleaned, and transformed datasets are excluded from the retention-managed file list.

This includes `data/transformed/excluded_records.json`, which remains available as an active transformation output.

**Responsible Personnel**

The authorized pipeline developer or maintainer is responsible for initiating retention operations, reviewing eligible files, managing retention holds, and monitoring archive and deletion results.

**Manual Execution**

The retention process can be executed manually using the following commands from the pipeline project directory.

Preview eligible files without archiving or deleting:

```powershell
uv run python src/pipeline/retention_management.py
```

Apply archiving and deletion to eligible files:

```powershell
uv run python src/pipeline/retention_management.py --apply
```

The first command uses dry-run mode and reports files eligible for retention processing without modifying them.

The second command performs actual archiving and deletion, provided that no retention hold is active.

The retention management process is manually initiated; no separate automatic retention schedule is configured.

### 9.7 Operational Logs and Audit Records

Operational logs support monitoring, error investigation, troubleshooting, and traceability of pipeline activities.

These logs may contain information such as execution timestamps, pipeline run IDs, batch IDs, record counts, validation results, applied rules, error messages, and processing durations.

Operational logs included in the retention configuration follow the 90-day file-based retention policy.

The transformation validation log also records critical failures and non-critical warnings. Critical validation failures prevent the validation flow from proceeding successfully, while non-critical warnings are recorded without automatically stopping the process.

Audit records, if required by the project or institution, should be maintained separately from operational logs and may require a longer retention period.

These records should preserve important information about pipeline execution, data changes, administrative activities, and other events required for accountability.

Operational logging, rejection and quarantine records, and file-based retention management support audit traceability.

Long-term audit-record storage and retention are separate from operational log retention.

## 10. Transformation Acceptance and Handover Rules

### 10.1 Purpose

The Transformation Acceptance and Handover Stage determines whether the output generated by the Transformation Stage meets the requirements for proceeding to the Load Stage. It evaluates transformation validation results, output file availability, record counts, and the rejection rate before approving the transfer of transformed data.

This stage prevents invalid or unverified transformed data, and incomplete results without the required review, from reaching Loading. Each transformation batch receives one of three decisions: **APPROVED**, **MANUAL_REVIEW**, or **REJECTED**.

### 10.2 Rejection-Rate Threshold

The project defines a **1% rejection-rate warning threshold** for Transformation Acceptance. Exceeding it requires manual review; it is not an automatic rejection when critical checks pass.

The 1% warning threshold flags an elevated proportion of excluded Transformation combinations for manual review without automatically rejecting a batch whose critical checks pass. Exceeding the threshold requires review before Loading.

The rejection rate is calculated using:

**Rejection Rate = (Rejected Records / Total Attempted Records) × 100**

Where:

- **Rejected Records:** Number of transformation records excluded from the output.
- **Total Attempted Records:** Number of successfully transformed output records plus rejected records.

The threshold must be approved before production use and must not be changed after reviewing a batch's results.

### 10.3 Acceptance Decision Rules

| Validation Condition | Acceptance Criteria | Pipeline Action | Decision Type | Responsible Role |
|---|---|---|---|---|
| All critical validation checks pass, required output files exist, and rejection rate is at or below 1%, with no warnings | All required conditions are satisfied | Approve the batch and proceed to Load | Automatic | ETL Pipeline |
| Critical checks pass, but non-critical warnings exist | Warnings are recorded and require assessment | Hold the batch for review | Manual | ETL Developer / Data Engineer |
| Rejection rate exceeds 1% | Rejection rate is above the approved threshold | Hold the batch for review | Manual | ETL Developer / Data Engineer |
| One or more critical validation checks fail | Required validation conditions are not satisfied | Reject the batch and prevent loading | Automatic | ETL Pipeline |
| Required transformed output files are missing or unreadable | Required output cannot be handed over | Reject the batch and quarantine its available outputs | Automatic | ETL Pipeline |
| Transformation metadata or validation results are missing or unreadable | Acceptance cannot be reliably evaluated | Stop acceptance and prevent loading; record the failure when possible | Automatic failure | ETL Pipeline |

### 10.4 Automatic Approval

A transformation batch is automatically approved when all of the following conditions are satisfied:

1. The transformation process completed successfully.
2. The transformation validation status is SUCCESS.
3. All critical validation checks passed.
4. Required transformed output files are available and readable.
5. The output record count is greater than zero.
6. The rejection rate is at or below 1%.
7. No non-critical warnings require manual review.

When all conditions are met, the pipeline records an **APPROVED** decision and creates a handover manifest for the Load Stage.

### 10.5 Manual Review

A batch is assigned **MANUAL_REVIEW** when critical validation checks pass but one or more non-critical warnings are present (including incomplete term results caused by missing/blank assessment scores or missing required summative assessments), or when the rejection rate exceeds 1%.

The batch must not proceed to Load until an authorized ETL Developer or Data Engineer reviews the validation results, rejection details, and transformation output.

The reviewer must determine whether the batch can be approved for loading or should be rejected. The review decision and explanation must be documented.

### 10.6 Rejection or Failure

A batch is assigned **REJECTED** when a critical validation check fails, required output files are unavailable, or the acceptance process cannot verify the transformation results.

Rejected batches are prevented from proceeding to Load. Available output files are copied to the transformation acceptance quarantine directory for investigation.

The ETL Developer or Data Engineer must investigate the failure and determine whether the Transformation Stage should be corrected and rerun. Rejected records must not be silently discarded or automatically loaded.

### 10.7 Handover Requirements

Only batches with **`APPROVED`** and **`PROCEED_TO_LOAD`** in the Transformation Acceptance handover may proceed to the Load Stage. Loading may still place an approved batch on hold for separate non-critical Loading warnings.

The handover includes the following:

| Handover Information | Description |
|---|---|
| Transformation Run ID | Identifies the transformation execution. |
| Parent Extraction Run ID | Identifies the extraction run used as the source. |
| Batch ID | Identifies the transformation batch. |
| Acceptance Decision | APPROVED, MANUAL_REVIEW, or REJECTED. |
| Rejection Rate | Percentage of rejected transformation records. |
| Records Output | Number of successfully transformed records. |
| Records Rejected | Number of records excluded during transformation. |
| Validation Results | Transformation validation status and individual checks. |
| Output Files | Student-subject results, term-grade results, and excluded records. |
| Decision Timestamp | Date and time the acceptance decision was recorded. |

Transformation Acceptance generates a manifest and snapshot of the three Transformation outputs. Approved manifests reside at `data/handover/approved/<transformation_run_id>.json`, with approved files under `data/handover/approved/<transformation_run_id>/outputs/`. Pending-review manifests reside in `data/handover/pending_review/`, and rejected batches are recorded under `data/quarantine/transformation_acceptance/`.

Loading verifies the approved decision, expected filenames, safe snapshot paths, JSON structure, record counts, and student-subject reconciliation before writing to SQLite. Loading separately evaluates non-critical warnings and may hold the batch for review.

### 10.8 Decision Summary

| Overall Condition | Acceptance Decision | Pipeline Action |
|---|---|---|
| All critical checks pass, no warnings, rejection rate at or below 1% | APPROVED | Proceed to Load |
| Critical checks pass, but non-critical warnings exist | MANUAL_REVIEW | Hold batch |
| Critical checks pass, but rejection rate exceeds 1% | MANUAL_REVIEW | Hold batch |
| One or more critical checks fail | REJECTED | Stop and quarantine |
| Required output is missing | REJECTED | Stop and quarantine when possible |

### 10.9 Acceptance Logs and Monitoring

Each acceptance decision is recorded in `data/logs/transformation_acceptance_logs.jsonl`.

The log records the transformation run ID, batch ID, acceptance decision, rejection rate, record counts, validation results, decision timestamp, and error details when applicable.

These records provide traceability for approved, reviewed, and rejected transformation batches and support investigation of data quality issues.

### 10.10 Responsibilities

- **ETL Pipeline:** Performs acceptance checks, calculates rejection rates, assigns automatic decisions, and generates handover manifests.
- **ETL Developer / Data Engineer:** Reviews batches requiring manual approval, investigates rejected batches, and authorizes their release to the Load Stage.
- **Load Stage:** Accepts only batches with an APPROVED handover manifest and verifies the required output files before loading.


## 11. Common Transformation Problems and Mitigation

### 11.1 Purpose

This section identifies common Transformation problems, their possible causes, their effects on academic performance calculations, and the applicable mitigations.

The purpose is to ensure that student academic records are transformed accurately and consistently before they proceed to the Transformation Validation and Acceptance Stages.

### 11.2 Common Transformation Problems

The following table identifies Transformation problems relevant to the EduLITE student, subject, assessment, and assessment-score data.

| Problem | Possible Cause | Impact on the Transformation Process | Solution or Mitigation |
|---|---|---|---|
| Duplicate assessment scores | Multiple score records exist for the same student and assessment. | Duplicate records may cause inaccurate score calculations or prevent the affected term result from being completed. | Detect duplicate student-assessment combinations and quarantine affected records for review. |
| Missing required summative assessments | Required Summative Test 1, Summative Test 2, or Term Exam records are unavailable. | The summative component cannot be fully calculated, resulting in an incomplete term grade. | Check for all required summative assessments and mark affected term results as incomplete until the missing assessments are available. |
| Invalid assessment scores | A score is negative, non-numeric, or greater than the assessment's Highest Possible Score (HPS). | Invalid scores may produce incorrect percentages and Initial Grades. | Validate score values against the assessment HPS and quarantine records that fail validation. |
| Missing student or subject references | Academic records reference student or subject IDs that do not exist in the cleaned datasets. | The transformation process cannot correctly associate academic records with their corresponding students or subjects. | Validate student and subject references before calculation and reject records with invalid references. |
| Unsupported assessment categories | An assessment contains a missing or unsupported category value instead of an accepted category. | The assessment may be excluded from the grading calculation, resulting in incomplete or inaccurate academic results. | Validate categories against the supported values: `written_work`, `performance_task`, `summative_test`, and `term_exam`. Quarantine unsupported records. |
| Duplicate assessment sequences | Multiple assessments have the same subject, term, category, and sequence number. | The transformation process may not be able to identify the correct assessment for summative calculations. | Check assessment sequence uniqueness and quarantine duplicate assessment definitions for review. |
| Missing student-subject assignments | A student has an empty or missing `subjectIds` array. | The student's academic results may not be generated because no assigned subjects are available for processing. | Identify students without assigned subjects and record them in transformation exclusions or warning logs for review. |
| Inconsistent assessment HPS | An assessment has a missing, zero, negative, or invalid `totalItems` value. | Assessment percentages cannot be calculated reliably because the total possible score is invalid. | Validate the HPS before calculating percentages and quarantine assessments with invalid total item values. |
| Missing assessment scores | No score record exists for a student in an existing assessment, or the score is blank/rejected during cleaning. | The affected category percentage and term grade cannot be finalized without assuming an unrecorded score. | Mark the affected assessment component and term result as `INCOMPLETE` (`initial_grade` and `term_grade` remain `null`) and hold the batch for `MANUAL_REVIEW` during Acceptance and Loading rather than defaulting the score to zero. |
| Transformation rerun produces inconsistent output | A previous batch is rerun without properly isolating its output files or records. | Results from different transformation runs may become mixed or overwritten, leading to inconsistent downstream data. | Use unique transformation run IDs and batch-specific output directories. Ensure reruns process the same source batch consistently. |
| Late-arriving academic records | Student grades or assessment records are added or updated after the extraction batch has completed. | Newly available records may not appear in the current transformation results. | Reprocess an appropriate lookback window or manually trigger a new extraction and transformation run when updated source records become available. |
| Unexpected source schema changes | MongoDB fields are renamed, removed, or changed to unexpected data types. | The transformation process may fail or produce incomplete results because expected fields are unavailable. | Validate required fields and data types before transformation. Stop processing affected records and log schema-related errors for investigation. |

### 11.3 Problem Handling and Recovery

When a transformation problem is detected, the pipeline must apply the appropriate handling procedure based on its severity and effect on academic results.

| Problem Severity | Handling Procedure | Expected Result |
|---|---|---|
| Critical | Stop the affected processing operation, record the error, and prevent invalid results from proceeding to the next stage. | The affected batch is held or rejected until the issue is resolved. |
| Warning | Record the issue and allow unaffected records to continue processing when safe. | Valid results are preserved while affected results are flagged for review. |
| Incomplete Result | Mark the affected term result as incomplete and include the reason in the transformation output or review information. | The result requires further investigation before acceptance. |
| Recoverable | Correct the underlying data or source issue and rerun the affected batch. | Corrected results are generated and validated again. |

### 11.4 Logging and Monitoring

Transformation problems are recorded to support troubleshooting, monitoring, and corrective action.

The pipeline uses the following records and storage locations:

| Log or File | Purpose |
|---|---|
| `transformation_logs.jsonl` | Records transformation execution details, processing counts, validation results, warnings, and errors. |
| `transformation_quarantine.jsonl` | Stores records rejected during transformation, including their associated reasons and error codes. |
| `student_subject_results.json` | Stores generated student and subject performance results. |
| `term_grade_results.json` | Stores calculated term results, including incomplete results that require further review. |
| `excluded_records.json` | Stores records excluded from the transformation output and their corresponding reasons. |
| `transformation_acceptance_logs.jsonl` | Records acceptance decisions, rejection rates, manual review information, and batch handover results. |

These records help the ETL Developer or Data Engineer identify transformation problems, investigate affected academic records, and determine whether a batch is ready for the Load Stage.

### 11.5 Mitigation Summary

The Transformation Stage must prioritize data accuracy, consistency, and traceability. Invalid records must not silently enter academic performance calculations, while incomplete results must be identified and handled according to the established grading rules.

Through validation checks, record quarantine, transformation logs, and manual review procedures, the pipeline can reduce inaccurate calculations and prevent unreliable academic results from proceeding to the Load Stage.

