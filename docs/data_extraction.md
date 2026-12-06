# Data Extraction Documentation

## 1. Data Source and Extraction Specification
### 1. Source System

- **System Name:** 
EduLITE: Learning Performance Monitoring System With Assessment Analytics For Navotas Elementary School

- **Purpose:** 
The EduLITE system is designed to manage student academic records, assessment results, and learning performance data to help teachers monitor student progress and identify areas that may require academic support.

### 2. Source Database

- **Database Management System:** MongoDB
- **Source:** EduLITE MongoDB Atlas collections; JSON dataset snapshots are prepared separately before Extraction validation.

### 3. Extraction Method

**Extraction Process:**
The five EduLITE collections—Students, Sections, Subjects, Assessments, and Assessment Scores—are retrieved separately from MongoDB Atlas and represented as JSON datasets. The Extraction Stage validates these five datasets, records their counts and data-quality results, and creates a verified, run-specific handover for Transformation. Source retrieval remains independent of the ETL pipeline runner.

**Extraction Tool/Technology:**
Python and PyMongo support the separate MongoDB retrieval process. `extraction.py` validates the five prepared JSON datasets and creates the Extraction handover. Prefect supports the Extraction validation flow and its scheduling; the flow does not retrieve fresh MongoDB records.

**Extraction Type:**
The upstream retrieval process uses **full extraction** of the selected collections. Each ETL Extraction run validates all records in the five prepared JSON datasets without an incremental source filter.

**Incremental Extraction Field and Logic:**
Not applicable because the process uses full extraction. No timestamp or extraction window limits the records selected for validation.

**Extraction Schedule:**
The Extraction validation flow supports a daily Prefect cron schedule of `0 16 * * *` (16:00 UTC, equivalent to **12:00 AM Philippine time** when configured in UTC), as well as manual execution. Fresh MongoDB retrieval is a separate prerequisite to validating refreshed data; activating the cron schedule requires the Prefect deployment and time zone to be configured.


### 4. Extraction Scope
**The Extraction Stage validates datasets representing the following EduLITE MongoDB collections:**
**Students** – student information such as student ID, name, grade level, and section.
**Sections** – section information such as section ID and section name.
**Subjects** – subject information such as subject ID and subject name.
**Assessments** – assessment information such as assessment ID, subject, category, academic term, sequence, and highest possible score.
**Assessment Scores** – student assessment results such as student ID, assessment ID, and earned score; the highest possible score comes from its assessment.

### 5. Source Limitations and Assumptions
**Schema Changes:**
Changes to the MongoDB collection structure or field names may affect upstream retrieval and subsequent JSON validation, requiring updates to the applicable scripts and schema rules.

**Database Access:**
The separate data-retrieval process requires access to MongoDB Atlas and valid credentials. Extraction validation requires readable JSON datasets and does not establish a MongoDB connection.

**Historical Records:**
The extraction assumes that the required student, subject, section, assessment, and assessment score records are available in the source database.

**Data Availability:**
The extraction assumes that the required collections and fields exist and contain the necessary records for the pipeline.

**Source Connectivity:**
Temporary MongoDB Atlas connection problems may interrupt the separate retrieval process. Missing or unreadable JSON datasets stop Extraction validation.

## 2. Source Tables and Column Specifications


| **Name** | **Purpose** | **Important Columns and Data Types** | **Primary Key / Unique Identifier** | **Relevant Relationship** | **Reason for Inclusion** |
|---|---|---|---|---|---|
| Students | Stores student information needed for academic performance records. | `_id` (ObjectId); `name` (String); `grade` (Integer); `sectionId` (ObjectId); `subjectIds` (Array) | `_id` | `sectionId` → `Sections`; `studentId` → `Assessment Scores`; `subjectIds` → `Subjects` | Needed to identify the student, grade level, section, and subjects associated with the student. |
| Sections | Stores the sections assigned to students. | `_id` (ObjectId); `name` (String) | `_id` | `_id` → `Students.sectionId` | Needed to identify the student's section. |
| Subjects | Stores the subjects associated with student assessments. | `_id` (ObjectId); `name` (String) | `_id` | `_id` → `Assessments.subjectId` | Needed to identify the subject associated with assessment results. |
| Assessments | Stores information about assessments used to evaluate students. | `_id` (ObjectId); `name` (String); `subjectId` (ObjectId); `totalItems` (Integer); `term` (Integer); `category` (String); `sequence` (Integer, where applicable) | `_id` | `subjectId` → `Subjects`; `_id` → `Assessment Scores.assessmentId` | Needed to connect assessment scores to subjects and determine the total number of items for grade calculations. |
| Assessment Score | Stores the scores obtained by students in assessments. | `_id` (ObjectId); `studentId` (ObjectId); `assessmentId` (ObjectId); `score` (Integer) | `_id` | `studentId` → `Students`; `assessmentId` → `Assessments` | Provides the actual assessment scores used to calculate student performance and average grades. | 


## 3. Extraction Validation and Data Quality Checks
The Extraction Stage validates the five JSON datasets for required fields, identifiers, uniqueness, record structure, file completeness, and counts before creating the Transformation handover. It does not connect to MongoDB Atlas. The four strict collections must have **zero invalid records**, while `assessmentScores` may have **up to and including 0.3% invalid records**. Flagged score records remain in the handover for rejection by Data Cleaning.

| **Check Name** | **Target** | **Purpose** | **Validation Criteria** |
|---|---|---|---|
| **Input Availability** | Five JSON datasets in `data/raw/` | Ensure all expected Extraction inputs exist and can be read. | **PASS** if all five files exist, are valid JSON arrays, and are readable. **FAIL** otherwise. |
| **Required Fields** | Fields in each of the five datasets | Detect missing, null, or blank required values. | Count missing field occurrences and affected records; include affected records in each collection's invalid-record total. |
| **Required Identifiers** | `_id`, `studentId`, `assessmentId`, `sectionId`, `subjectId`, where applicable | Detect missing identifiers needed for relationships. | Count missing identifier occurrences and affected records; apply the collection's invalid-record threshold. |
| **Primary Key Uniqueness** | `_id` in each collection | Detect repeated document identifiers. | Count duplicate-ID records and apply the collection's invalid-record threshold. |
| **Record Structure** | Every JSON array entry | Prevent non-object entries from being treated as valid records. | Count invalid-structure records and apply the collection's invalid-record threshold. |
| **Collection Acceptance Threshold** | `students`, `sections`, `subjects`, `assessments`, `assessmentScores` | Decide whether a validated dataset can proceed. | First four collections require **0 invalid records**. `assessmentScores` requires `invalid_records / total_records ≤ 0.003` (0.3%). |
| **Record Count** | All five datasets | Confirm the handover preserves validated source counts. | **PASS** if the copied snapshot counts match the validated JSON array counts. |
| **Handover Integrity** | Run-specific handover and manifest | Prevent changed or incomplete snapshots from reaching Transformation. | **PASS** if all five files, their counts, and SHA-256 checksums match the handover manifest. |
| **Extraction Errors and Interruptions** | Extraction execution | Detect unreadable files or incomplete validation and handover. | **FAIL** if any required file is unreadable, malformed, or its handover cannot be completed. |

### Validation Outcome

A run receives `SUCCESS` only when all five collection-specific thresholds pass and the verified handover is created. The manifest records `VALIDATED` when no invalid records are found, or `ACCEPTED_WITH_WARNINGS` when invalid assessment-score records remain within 0.3%. Failed validation, missing files, count discrepancies, or checksum mismatches block handover. Extraction uses `SUCCESS` and `FAILED` states; it does not issue `MANUAL_REVIEW` decisions.

These checks cover Extraction only. Data Cleaning and Transformation handle record rejection, value standardization, grade calculations, and other business rules.

## 4. Extraction Metadata and Log Specification

The EduLITE pipeline records Extraction metadata and logs for every run, including validation counts, collection acceptance thresholds, warnings, and a run-specific handover manifest. Flagged invalid-record counts do not indicate that records have been removed during Extraction.

### Extraction Metadata Fields

| *Field Name* | *Purpose* | *Example Value or Format* |
|---|---|---|
| pipeline_run_id | Identifies the Extraction execution and related handover. | `EXT_YYYYMMDD_HHMMSS_microseconds_suffix` |
| table_or_file_name | Identifies the validated collection or a run summary/error entry. | `students`, `sections`, `subjects`, `assessments`, `assessmentScores`, `PIPELINE_SUMMARY`, `PIPELINE_ERROR` |
| output_file | Records the dataset path validated by Extraction. | `data/raw/students.json` (path stored in the log) |
| extraction_start_timestamp | Records the date and time when the extraction started. | 2026-10-15T09:15:30.650768+00:00 (ISO 8601) |
| extraction_end_timestamp | Records the date and time when the extraction finished. | 2026-10-15T09:15:30.709084+00:00 (ISO 8601) |
| extraction_status | Indicates whether the extraction completed successfully or encountered an error. | SUCCESS (String) |
| records_read | Records the total number of records read from the source collection. | 3 (Integer) |
| records_extracted | Records the number of records preserved in the validated input; flagged records are not removed at this stage. | Integer |
| records_rejected | Counts invalid/flagged raw records; these remain in the handover if the collection stays within its threshold. | Integer |
| extraction_window | Indicates complete JSON dataset validation instead of a time-filtered subset. | `FULL` |
| validation_results | Stores the results of validation checks performed during extraction. | JSON Object containing Boolean and Integer values |
| error_message | Records error details when an extraction encounters a problem. | null (No error) |
| extraction_duration_seconds | Measures the validation and handover execution time. | Float, seconds |
| handover_directory | Identifies the verified run-specific snapshot used by Transformation. | `data/handover/extraction/<extraction_run_id>/` |
| handover_manifest | Identifies the manifest containing file counts, checksum values, and handover status. | `handover_manifest.json` |
| warning_message | Records accepted score-record warnings within the 0.3% threshold. | Message or `null` |

### Extraction Validation Log Fields

The validation_results object contains the following fields, depending on the extraction run and log entry.

| *Field Name* | *Purpose* | *Example Value or Format* |
|---|---|---|
| extraction_completed | Confirms that the required JSON dataset was read and validated as an array. | true (Boolean) |
| required_fields_present | Verifies that extracted records contain the required fields. | true (Boolean) |
| required_identifiers_present | Confirms that required identifiers exist in extracted records. | true (Boolean) |
| primary_key_unique | Verifies that primary key values are unique within the validated collection. | true (Boolean) |
| record_structure_valid | Confirms all array entries are objects. | true (Boolean) |
| missing_field_count | Counts missing required-field occurrences (one record may contribute more than one). | 0 (Integer) |
| missing_identifier_count | Counts missing required-identifier occurrences. | 0 (Integer) |
| duplicate_id_count | Records the number of duplicate identifiers detected. | 0 (Integer) |
| invalid_structure_count | Counts JSON array entries that are not record objects. | 0 (Integer) |
| invalid_record_count | Counts distinct records flagged by one or more validation checks. | 0 (Integer) |
| missing_required_records_count | Counts records with at least one missing required field. | 0 (Integer) |
| missing_required_fields_by_name | Records missing values by required field name. | JSON object |
| rejection_rate_percent | Records each collection's invalid-record percentage. | Number |
| rejection_threshold_percent | States the collection's permitted invalid-record percentage. | 0 or 0.3 |
| rejection_rate_within_threshold | Confirms the collection meets its applicable limit. | Boolean |
| source_sha256 | Checks the validated input against the handover snapshot. | SHA-256 string |
| record_counts_match | Confirms that the number of records read matches the number of successfully extracted records. | true (Boolean) |
| output_file_exists | Confirms that the extracted JSON output file exists. | true (Boolean) |
| source_connection | Indicates that the input dataset directory is available; it is not a MongoDB connectivity test. | true (Boolean) |
| required_collections | Confirms all five required JSON datasets are present. | true (Boolean) |
| all_collections_completed | Confirms that all selected collections completed extraction. | true (Boolean) |
| all_collection_checks_passed | Confirms that all collection-level validation checks passed. | true (Boolean) |

### Use of Metadata and Logs

*Monitoring:* Extraction logs are used to monitor pipeline execution through timestamps, extraction statuses, record counts, and execution durations. These fields help determine whether each extraction completed successfully and whether the expected records were extracted.

*Troubleshooting:* Logs help identify extraction problems by recording errors, failed validation checks, missing fields, duplicate identifiers, and record-count mismatches. This information allows developers to locate the affected collection and investigate the cause of the issue.

*Auditing:* Each extraction is assigned a unique pipeline_run_id, allowing records to be traced to a specific execution. Timestamps, collection names, extracted record counts, and validation results provide evidence of when and how extraction operations were performed.

*Recovery:* When an extraction fails, the logs can identify incomplete or unsuccessful collections that need to be processed again. Since the source retrieval is full-batch and separate, affected datasets can be refreshed and revalidated. Versioned handover snapshots preserve accepted batches for traceable reprocessing.


## 5. Log Retention and Access

The Extraction logs of the EduLITE ETL Pipeline are subject to the 90-day operational retention policy for monitoring, troubleshooting, auditing, and recovery.

| **Item** | **Specification** |
|---|---|
| **Log Retention Period** | Operational Extraction logs are eligible for retention processing after **90 days** based on file modification time. This period provides sufficient time to review recent extraction runs, investigate errors, and recover from failures. |
| **Storage Location** | Logs are stored in `data/logs/extraction_logs.jsonl`. |
| **Access Permissions** | Access is restricted to authorized project members through operating-system permissions and administrative controls. Database credentials and other secrets must not appear in log files. |
| **Archiving Requirements** | Eligible operational logs are archived in verified ZIP files before deletion. Records needed beyond the normal period require a retention hold or a separately managed audit archive. |
| **Deletion Rules** | Operational logs may be deleted after the 90-day retention period, provided they are no longer needed for troubleshooting, auditing, recovery, or unresolved investigations. |
| **Responsible Process** | The pipeline maintainer manages retention holds, archive verification, and the decision to apply eligible deletions. |

### Operational Logs and Audit Records

**Operational Logs**

Operational logs record extraction run IDs, timestamps, statuses, record counts, validation results, and error messages. They are used to monitor pipeline execution and troubleshoot failures.

**Audit Records**

Audit records that require longer preservation are held or separately archived under authorized access. The operational 90-day archive process does not independently provide long-term audit-record access controls.

### Retention and Access Review

The pipeline maintainer periodically reviews the retention period, active holds, archive integrity, and access permissions to avoid premature deletion.

## 6. Extraction Data Contract and Naming Convention

The EduLITE pipeline validates the five JSON datasets representing the MongoDB collections, preserves the original fields in `data/raw/`, and creates a verified snapshot under `data/handover/extraction/<extraction_run_id>/` for Transformation.

## 6.1 Required Schema

| Collection | Required Fields | Data Types |
|---|---|---|
| `students` | `_id`, `name`, `grade`, `sectionId` | ObjectId, String, Integer, ObjectId |
| `sections` | `_id`, `name` | ObjectId, String |
| `subjects` | `_id`, `name` | ObjectId, String |
| `assessments` | `_id`, `name`, `subjectId`, `totalItems` | ObjectId, String, ObjectId, Integer |
| `assessmentScores` | `_id`, `studentId`, `assessmentId`, `score` | ObjectId, ObjectId, ObjectId, Integer |

The `_id` field must be unique. The pipeline checks required fields, identifiers, duplicate IDs, JSON record structure, collection-specific invalid-record thresholds, record counts, and handover file checksums.

### 6.2 Naming Convention

- **Collection names:** Preserve the exact MongoDB names, such as `assessmentScores`.
- **Output filenames:** Use the collection name with a `.json` extension, such as `students.json`.
- **Source fields:** Preserve original names, such as `studentId` and `sectionId`.
- **Log fields:** Use `snake_case`, such as `pipeline_run_id` and `records_extracted`.
- **Identifiers:** Use `_id` for document IDs and reference fields such as `studentId` and `assessmentId` for related records.

### 6.3 Schema Consistency

The pipeline validates required fields, identifiers, record structure, duplicate IDs, per-collection acceptance thresholds, and handover file counts and SHA-256 checksums. Changes to expected field names or types must be reviewed so that Transformation continues to receive compatible records.

#### Source-to-Standardized Field Mapping

The Extraction validation stage preserves field names and values in the verified JSON handover; field renaming and cleaning are not performed.

| Source Column | Standardized Column | Mapping Type |
|---|---|---|
| `_id` | `_id` | No change |
| `studentId` | `studentId` | No change |
| `sectionId` | `sectionId` | No change |
| `assessmentId` | `assessmentId` | No change |
| `subjectId` | `subjectId` | No change |



## 7. Extraction Acceptance and Handover Rules

### 7.1 Acceptance Decision Rules
Extraction acceptance is determined by five per-collection invalid-record thresholds, file readability, and the verified snapshot. These decisions do not grant approval for Loading; that decision belongs to Transformation Acceptance.

| *Overall Condition* | *Acceptance Decision* | *Pipeline Action* | *Decision Type* |
|---|---|---|---|
| All five datasets are readable, contain no invalid records, and the handover counts and checksums match. | `SUCCESS`; manifest `VALIDATED` | Publish a verified snapshot for Transformation. | Automatic |
| `assessmentScores` has invalid records within 0.3%, the other four collections have none, and snapshot verification passes. | `SUCCESS` with warning; manifest `ACCEPTED_WITH_WARNINGS` | Preserve the raw snapshot; Cleaning rejects invalid score records. | Automatic |
| A strict dataset has an invalid record, score invalid-record rate exceeds 0.3%, or required data/snapshot verification fails. | `FAILED` | Block the handover and record the failure for investigation. | Automatic |

### 7.2 Automatic Approval
Extraction records `SUCCESS` and publishes its handover when all of the following conditions are met:

1. All five prepared JSON datasets are present, readable, and formatted as arrays.
2. `students`, `sections`, `subjects`, and `assessments` have zero invalid records.
3. The `assessmentScores` invalid-record rate does not exceed 0.3%.
4. Missing fields, missing identifiers, duplicate IDs, and invalid structures are included in the applicable invalid-record count.
5. The run-specific handover preserves the record counts and SHA-256 checksums of the validated input.
6. The Extraction metadata and handover manifest are recorded.

The handover status is `VALIDATED` with zero flagged records or `ACCEPTED_WITH_WARNINGS` with permitted score-record issues. Neither status is a Transformation Acceptance `APPROVED` decision.

### 7.3 Manual Review
Extraction does not assign a `MANUAL_REVIEW` status or provide a manual approval action. Valid score-record warnings within the 0.3% limit proceed automatically to Cleaning; all threshold or snapshot failures receive `FAILED` and block handover.

The ETL Developer or pipeline maintainer investigates failed runs, including schema differences, unexpected counts, unreadable datasets, and integrity mismatches. Any correction requires a new Extraction validation run and verified handover. Manual investigation cannot override a critical failure or directly release data to Loading.

### 7.4 Rejection and Failure Handling
An Extraction run receives `FAILED` and does not produce a verified handover if a strict dataset contains invalid records, the `assessmentScores` invalid-record rate exceeds **0.3%**, a required JSON dataset is unavailable or malformed, or the snapshot cannot be verified.

Examples include:

- Missing required fields, missing identifiers, duplicate `_id` values, or non-object entries in a strict collection.
- Invalid assessment-score records above the 0.3% limit.
- Missing files, malformed JSON, or non-array datasets.
- Mismatched record counts or SHA-256 checksums during handover.
- Interrupted validation or unsuccessful handover creation.

Recovery procedure:

1. Inspect the failed Extraction run ID, error details, and affected dataset.
2. Block that attempt from downstream handover; do not substitute an older successful snapshot.
3. Correct the prepared data or execution problem.
4. Revalidate all five datasets and create a new verified handover.
5. Resume Transformation only after the latest Extraction attempt succeeds.

Automatic retry and separate rejected-snapshot quarantine are outside this Extraction workflow. Failure investigation and rerunning are controlled by the pipeline maintainer.

### 7.5 Handover to the Transformation Stage
A successful Extraction run creates a verified, run-specific snapshot at `data/handover/extraction/<extraction_run_id>/`, containing the five original JSON datasets and `handover_manifest.json`.

| *Handover Item* | *Description* | *Purpose* |
|---|---|---|
| Extracted JSON files | `students.json`, `sections.json`, `subjects.json`, `assessments.json`, and `assessmentScores.json`. | Supplies uncleaned records for Transformation. |
| Run metadata | Extraction run ID, timestamps, per-collection statuses, record counts, and duration. | Traces the snapshot to its validation run. |
| Validation summary | Five validation counters, missing required fields, thresholds, and warning details. | Records the per-collection acceptance checks. |
| Output manifest | `handover_manifest.json` with `pipeline_run_id`, handover status, file counts, and SHA-256 digests. | Supports exact snapshot verification by Transformation. |

Transformation Input, Profiling, and Cleaning read the verified snapshot instead of the changeable `data/raw/` datasets. A later failed Extraction attempt blocks downstream handover rather than allowing an older successful snapshot to be reused. Only Transformation Acceptance authorizes Loading.

### 7.6 Responsibilities and Operational Boundaries
**Extraction Stage:** Validates all five JSON datasets, records required-field and identifier issues, applies the collection-specific thresholds, logs `SUCCESS` or `FAILED`, and creates a SHA-256-verified handover when the batch passes.

**Separate Data Retrieval:** Retrieves the five MongoDB datasets before Extraction validation. It is not part of the ETL runner or the Extraction handover approval decision.

**ETL Developer / Pipeline Maintainer:** Reviews failed attempts, corrects input or execution problems, initiates reruns, and manages access and retention. Extraction does not include manual batch-approval, automatic retry, or rejected-output quarantine actions.

**Transformation Stage:** Verifies the latest Extraction handover and performs profiling, cleaning, grading, validation, and acceptance before Loading becomes eligible.

## 8. Common Extraction Problems and Mitigation

The separate source-retrieval process prepares five JSON datasets. Extraction validates these datasets and publishes a verified snapshot. The following table identifies source-retrieval, JSON-validation, and handover problems.

### 8.1 Common Problems and Solutions

| Problem Description | Possible Cause | Impact on Extraction | Solution or Mitigation |
|---|---|---|---|
| MongoDB connection failure during separate retrieval | Network restrictions, incorrect connection settings, or disallowed Atlas access. | A fresh dataset cannot be prepared for Extraction. | Resolve the upstream connection issue before starting validation of refreshed JSON datasets. |
| Required JSON dataset is missing | A required dataset was not prepared or has an incorrect filename. | Extraction cannot validate the complete batch. | Verify the five expected JSON filenames and regenerate the missing dataset separately. |
| Missing required fields or identifiers | Source records do not contain fields required by the schema. | Invalid records are counted; strict collections fail, while score records must remain within 0.3%. | Correct upstream data or allow permitted score warnings to be handled by Data Cleaning. |
| Duplicate document identifiers | Duplicate `_id` values are present in a dataset. | Duplicate records contribute to the invalid-record count and may block handover. | Investigate duplicates and apply the per-collection acceptance rule. |
| Handover count or checksum mismatch | Input changes after validation or the snapshot is incomplete. | Transformation cannot verify a trustworthy source batch. | Block handover, preserve the error, and repeat validation against stable inputs. |
| Verified JSON handover cannot be generated | File permissions, missing space, or a failed snapshot copy. | The accepted handover is unavailable. | Resolve the storage or permission issue and rerun Extraction validation. |
| Prefect server connection failure | The configured Prefect API becomes unreachable. | Flow execution or status reporting may fail. | Check Prefect server availability and configuration before rerunning the tracked flow. |

### 8.2 Monitoring and Handover

The extraction stage records metadata such as the pipeline run ID, collection name, timestamps, extraction status, record counts, validation results, duration, and error information.

Before handover, the pipeline verifies that:

1. All five required JSON datasets exist and can be validated.
2. Required fields and identifiers are counted against each collection’s limit.
3. The four strict datasets meet the zero-invalid rule, and assessment-score invalid records do not exceed 0.3%.
4. The five handover files and manifest exist and pass count and SHA-256 verification.
5. The extraction logs indicate successful completion.

Only `SUCCESS` Extraction batches with verified handovers proceed to Transformation. Extraction does not remove flagged raw score records; Data Cleaning handles invalid records, and Transformation Acceptance determines whether results may proceed to Loading.

Extraction validates JSON data and handover integrity; separate source retrieval handles MongoDB connectivity. Extraction does not offer automatic retries or an Extraction-specific manual approval status.

