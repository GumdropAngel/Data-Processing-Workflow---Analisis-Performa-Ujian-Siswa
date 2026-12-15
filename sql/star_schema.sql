CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_student (
    student_key INTEGER PRIMARY KEY,
    student_id VARCHAR(32) UNIQUE NOT NULL,
    age INTEGER NOT NULL,
    gender VARCHAR(32) NOT NULL,
    education_level VARCHAR(64) NOT NULL,
    school_type VARCHAR(64) NOT NULL,
    family_income VARCHAR(64) NOT NULL,
    parent_education VARCHAR(64) NOT NULL,
    urban_rural VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_study_profile (
    study_profile_key INTEGER PRIMARY KEY,
    class_participation VARCHAR(32) NOT NULL,
    private_tuition INTEGER NOT NULL,
    study_consistency VARCHAR(32) NOT NULL,
    study_environment VARCHAR(32) NOT NULL,
    study_method VARCHAR(64) NOT NULL,
    revision_frequency VARCHAR(32) NOT NULL,
    notes_quality VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_lifestyle_digital (
    lifestyle_key INTEGER PRIMARY KEY,
    sleep_quality VARCHAR(32) NOT NULL,
    break_frequency VARCHAR(32) NOT NULL,
    motivation_level VARCHAR(32) NOT NULL,
    internet_access INTEGER NOT NULL,
    device_availability VARCHAR(32) NOT NULL,
    educational_app_usage VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_exam_outcome (
    exam_outcome_key INTEGER PRIMARY KEY,
    exam_difficulty VARCHAR(32) NOT NULL,
    performance_grade VARCHAR(8) NOT NULL,
    pass_status VARCHAR(16) NOT NULL,
    performance_level VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.fact_exam_performance (
    fact_id INTEGER PRIMARY KEY,
    student_key INTEGER NOT NULL REFERENCES dw.dim_student(student_key),
    study_profile_key INTEGER NOT NULL REFERENCES dw.dim_study_profile(study_profile_key),
    lifestyle_key INTEGER NOT NULL REFERENCES dw.dim_lifestyle_digital(lifestyle_key),
    exam_outcome_key INTEGER NOT NULL REFERENCES dw.dim_exam_outcome(exam_outcome_key),
    previous_exam_score DOUBLE PRECISION NOT NULL,
    previous_gpa DOUBLE PRECISION NOT NULL,
    attendance_percentage DOUBLE PRECISION NOT NULL,
    assignment_completion_rate DOUBLE PRECISION NOT NULL,
    study_hours_per_day DOUBLE PRECISION NOT NULL,
    self_study_hours DOUBLE PRECISION NOT NULL,
    online_learning_hours DOUBLE PRECISION NOT NULL,
    practice_tests_completed INTEGER NOT NULL,
    sleep_hours DOUBLE PRECISION NOT NULL,
    daily_screen_time DOUBLE PRECISION NOT NULL,
    physical_activity_hours DOUBLE PRECISION NOT NULL,
    stress_level DOUBLE PRECISION NOT NULL,
    online_course_hours DOUBLE PRECISION NOT NULL,
    exam_preparation_days INTEGER NOT NULL,
    questions_attempted INTEGER NOT NULL,
    questions_correct INTEGER NOT NULL,
    time_management_score DOUBLE PRECISION NOT NULL,
    exam_anxiety_level DOUBLE PRECISION NOT NULL,
    exam_score DOUBLE PRECISION NOT NULL,
    question_accuracy_pct DOUBLE PRECISION NOT NULL,
    total_digital_study_hours DOUBLE PRECISION NOT NULL,
    study_to_screen_ratio DOUBLE PRECISION NOT NULL,
    score_improvement DOUBLE PRECISION NOT NULL,
    is_pass INTEGER NOT NULL,
    had_missing_data INTEGER NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_fact_student_key ON dw.fact_exam_performance(student_key);
CREATE INDEX IF NOT EXISTS idx_fact_study_key ON dw.fact_exam_performance(study_profile_key);
CREATE INDEX IF NOT EXISTS idx_fact_lifestyle_key ON dw.fact_exam_performance(lifestyle_key);
CREATE INDEX IF NOT EXISTS idx_fact_outcome_key ON dw.fact_exam_performance(exam_outcome_key);

CREATE OR REPLACE VIEW dw.vw_student_analytics AS
SELECT
    f.fact_id,
    s.student_id,
    s.age,
    s.gender,
    s.education_level,
    s.school_type,
    s.family_income,
    s.parent_education,
    s.urban_rural,
    sp.class_participation,
    sp.private_tuition,
    sp.study_consistency,
    sp.study_environment,
    sp.study_method,
    sp.revision_frequency,
    sp.notes_quality,
    l.sleep_quality,
    l.break_frequency,
    l.motivation_level,
    l.internet_access,
    l.device_availability,
    l.educational_app_usage,
    eo.exam_difficulty,
    eo.performance_grade,
    eo.pass_status,
    eo.performance_level,
    f.previous_exam_score,
    f.previous_gpa,
    f.attendance_percentage,
    f.assignment_completion_rate,
    f.study_hours_per_day,
    f.self_study_hours,
    f.online_learning_hours,
    f.practice_tests_completed,
    f.sleep_hours,
    f.daily_screen_time,
    f.physical_activity_hours,
    f.stress_level,
    f.online_course_hours,
    f.exam_preparation_days,
    f.questions_attempted,
    f.questions_correct,
    f.time_management_score,
    f.exam_anxiety_level,
    f.exam_score,
    f.question_accuracy_pct,
    f.total_digital_study_hours,
    f.study_to_screen_ratio,
    f.score_improvement,
    f.is_pass,
    f.had_missing_data,
    f.loaded_at
FROM dw.fact_exam_performance f
JOIN dw.dim_student s ON f.student_key = s.student_key
JOIN dw.dim_study_profile sp ON f.study_profile_key = sp.study_profile_key
JOIN dw.dim_lifestyle_digital l ON f.lifestyle_key = l.lifestyle_key
JOIN dw.dim_exam_outcome eo ON f.exam_outcome_key = eo.exam_outcome_key;