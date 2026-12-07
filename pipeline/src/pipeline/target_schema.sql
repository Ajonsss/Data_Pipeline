-- EduLITE Stage 3 SQLite reporting schema. loading.py creates this automatically.

CREATE TABLE IF NOT EXISTS dim_sections (
    section_id TEXT PRIMARY KEY NOT NULL,
    section_name TEXT
);
CREATE TABLE IF NOT EXISTS dim_subjects (
    subject_id TEXT PRIMARY KEY NOT NULL,
    subject_name TEXT
);
CREATE TABLE IF NOT EXISTS dim_students (
    student_id TEXT PRIMARY KEY NOT NULL,
    student_name TEXT,
    grade_level INTEGER NOT NULL CHECK (typeof(grade_level) = 'integer' AND grade_level > 0),
    section_id TEXT NOT NULL REFERENCES dim_sections(section_id)
);
CREATE TABLE IF NOT EXISTS fact_term_grades (
    student_id TEXT NOT NULL REFERENCES dim_students(student_id),
    student_name TEXT,
    grade_level INTEGER NOT NULL CHECK (typeof(grade_level) = 'integer' AND grade_level > 0),
    section_id TEXT NOT NULL REFERENCES dim_sections(section_id),
    section_name TEXT,
    subject_id TEXT NOT NULL REFERENCES dim_subjects(subject_id),
    subject_name TEXT,
    term INTEGER NOT NULL CHECK (term IN (1,2,3) AND typeof(term) = 'integer'),
    status TEXT NOT NULL CHECK (status IN ('COMPLETE','INCOMPLETE')),
    written_work_percentage REAL CHECK (written_work_percentage IS NULL OR written_work_percentage BETWEEN 0 AND 100),
    performance_task_percentage REAL CHECK (performance_task_percentage IS NULL OR performance_task_percentage BETWEEN 0 AND 100),
    summative_test_percentage REAL CHECK (summative_test_percentage IS NULL OR summative_test_percentage BETWEEN 0 AND 100),
    initial_grade REAL CHECK (initial_grade IS NULL OR initial_grade BETWEEN 0 AND 100),
    term_grade INTEGER CHECK (term_grade IS NULL OR (typeof(term_grade) = 'integer' AND term_grade BETWEEN 0 AND 100)),
    term_grade_status TEXT NOT NULL CHECK (term_grade_status IN ('COMPLETE','INCOMPLETE','AWAITING_TRANSMUTATION')),
    batch_id TEXT NOT NULL,
    is_current INTEGER NOT NULL DEFAULT 1 CHECK (is_current IN (0,1)),
    PRIMARY KEY (student_id, subject_id, term)
);
CREATE INDEX IF NOT EXISTS idx_fact_term_grades_batch ON fact_term_grades(batch_id);
CREATE INDEX IF NOT EXISTS idx_fact_term_grades_subject ON fact_term_grades(subject_id);
CREATE TABLE IF NOT EXISTS load_batches (
    batch_id TEXT PRIMARY KEY NOT NULL,
    load_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    parent_extraction_run_id TEXT,
    batch_window TEXT,
    load_type TEXT NOT NULL,
    target_table TEXT NOT NULL,
    start_time TEXT NOT NULL,
    end_time TEXT NOT NULL,
    status TEXT NOT NULL,
    records_received INTEGER NOT NULL,
    records_inserted INTEGER NOT NULL,
    records_updated INTEGER NOT NULL,
    records_rejected INTEGER NOT NULL,
    validation_results TEXT NOT NULL,
    duration_seconds REAL NOT NULL,
    code_version TEXT NOT NULL,
    reviewer TEXT,
    remarks TEXT,
    error_message TEXT
);
