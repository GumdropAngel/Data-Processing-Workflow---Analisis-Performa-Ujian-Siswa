"""Build and idempotently load Star Schema tables into PostgreSQL Data Warehouse."""

from __future__ import annotations

import io
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_CLEANED_PATH = Path("data/staging/student_exam_performance_cleaned.parquet")
DEFAULT_DDL_PATH = Path("sql/star_schema.sql")

DIM_STUDENT_COLS = [
    "student_id",
    "age",
    "gender",
    "education_level",
    "school_type",
    "family_income",
    "parent_education",
    "urban_rural",
]

DIM_STUDY_COLS = [
    "class_participation",
    "private_tuition",
    "study_consistency",
    "study_environment",
    "study_method",
    "revision_frequency",
    "notes_quality",
]

DIM_LIFESTYLE_COLS = [
    "sleep_quality",
    "break_frequency",
    "motivation_level",
    "internet_access",
    "device_availability",
    "educational_app_usage",
]

DIM_OUTCOME_COLS = [
    "exam_difficulty",
    "performance_grade",
    "pass_status",
    "performance_level",
]

FACT_MEASURE_COLS = [
    "previous_exam_score",
    "previous_gpa",
    "attendance_percentage",
    "assignment_completion_rate",
    "study_hours_per_day",
    "self_study_hours",
    "online_learning_hours",
    "practice_tests_completed",
    "sleep_hours",
    "daily_screen_time",
    "physical_activity_hours",
    "stress_level",
    "online_course_hours",
    "exam_preparation_days",
    "questions_attempted",
    "questions_correct",
    "time_management_score",
    "exam_anxiety_level",
    "exam_score",
    "question_accuracy_pct",
    "total_digital_study_hours",
    "study_to_screen_ratio",
    "score_improvement",
    "is_pass",
    "had_missing_data",
]


def _build_dimension(df: pd.DataFrame, cols: list[str], key_name: str) -> pd.DataFrame:
    dim = df[cols].drop_duplicates().sort_values(by=cols).reset_index(drop=True)
    dim.insert(0, key_name, range(1, len(dim) + 1))
    return dim


def build_star_schema_tables(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Decompose cleaned DataFrame into Star Schema dimension and fact DataFrames."""
    dim_student = _build_dimension(df, DIM_STUDENT_COLS, "student_key")
    dim_study = _build_dimension(df, DIM_STUDY_COLS, "study_profile_key")
    dim_lifestyle = _build_dimension(df, DIM_LIFESTYLE_COLS, "lifestyle_key")
    dim_outcome = _build_dimension(df, DIM_OUTCOME_COLS, "exam_outcome_key")

    merged = (
        df.merge(dim_student[["student_key", "student_id"]], on="student_id", how="inner")
        .merge(dim_study, on=DIM_STUDY_COLS, how="inner")
        .merge(dim_lifestyle, on=DIM_LIFESTYLE_COLS, how="inner")
        .merge(dim_outcome, on=DIM_OUTCOME_COLS, how="inner")
    )

    loaded_at = datetime.now(timezone.utc).isoformat()
    fact = merged[
        ["student_key", "study_profile_key", "lifestyle_key", "exam_outcome_key"]
        + FACT_MEASURE_COLS
    ].copy()
    fact.insert(0, "fact_id", range(1, len(fact) + 1))
    fact["loaded_at"] = loaded_at

    return {
        "dim_student": dim_student,
        "dim_study_profile": dim_study,
        "dim_lifestyle_digital": dim_lifestyle,
        "dim_exam_outcome": dim_outcome,
        "fact_exam_performance": fact,
    }


def _copy_dataframe(cur, df: pd.DataFrame, full_table_name: str) -> None:
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)
    col_list = ", ".join(df.columns)
    cur.copy_expert(
        f"COPY {full_table_name} ({col_list}) FROM STDIN WITH (FORMAT CSV, NULL '')",
        buffer,
    )


def get_dw_connection():
    """Create a psycopg2 connection to the analytical PostgreSQL Data Warehouse."""
    return psycopg2.connect(
        host=os.getenv("DW_HOST", "postgres-dw"),
        port=int(os.getenv("DW_PORT", "5432")),
        dbname=os.getenv("DW_DB_NAME", "student_dw"),
        user=os.getenv("DW_USER", "dw_user"),
        password=os.getenv("DW_PASSWORD", "dw_password"),
    )


def load_star_schema(
    cleaned_path: Path = DEFAULT_CLEANED_PATH,
    ddl_path: Path = DEFAULT_DDL_PATH,
) -> dict:
    """Create Star Schema objects and atomically reload all dimension & fact tables."""
    cleaned_path = Path(cleaned_path)
    ddl_path = Path(ddl_path)

    if not cleaned_path.exists():
        raise FileNotFoundError(f"Cleaned Parquet not found: {cleaned_path}")
    if not ddl_path.exists():
        raise FileNotFoundError(f"Star Schema DDL not found: {ddl_path}")

    df = pd.read_parquet(cleaned_path)
    tables = build_star_schema_tables(df)
    ddl_sql = ddl_path.read_text(encoding="utf-8")

    conn = get_dw_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(ddl_sql)
                cur.execute(
                    """
                    TRUNCATE TABLE
                        dw.fact_exam_performance,
                        dw.dim_student,
                        dw.dim_study_profile,
                        dw.dim_lifestyle_digital,
                        dw.dim_exam_outcome;
                    """
                )
                for name in [
                    "dim_student",
                    "dim_study_profile",
                    "dim_lifestyle_digital",
                    "dim_exam_outcome",
                    "fact_exam_performance",
                ]:
                    _copy_dataframe(cur, tables[name], f"dw.{name}")
                    logger.info("Loaded %d rows -> dw.%s", len(tables[name]), name)
    finally:
        conn.close()

    return {
        "status": "loaded",
        "row_counts": {name: int(len(tdf)) for name, tdf in tables.items()},
    }


if __name__ == "__main__":
    result = load_star_schema()
    print(json.dumps(result, indent=2))