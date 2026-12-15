"""Data cleaning, standardization, feature engineering, and cleaning impact report."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_VALIDATED_PATH = Path("data/staging/student_exam_performance_validated.parquet")
DEFAULT_CLEANED_PATH = Path("data/staging/student_exam_performance_cleaned.parquet")
DEFAULT_IMPACT_REPORT_PATH = Path("reports/cleaning_impact_report.json")

NUMERIC_IMPUTE_COLS = [
    "previous_gpa",
    "attendance_percentage",
    "time_management_score",
]

CATEGORICAL_UNKNOWN_COLS = [
    "parent_education",
    "notes_quality",
    "sleep_quality",
]

INT_COLS = [
    "age",
    "private_tuition",
    "internet_access",
    "practice_tests_completed",
    "exam_preparation_days",
    "questions_attempted",
    "questions_correct",
]

FLOAT_COLS = [
    "previous_exam_score",
    "previous_gpa",
    "attendance_percentage",
    "assignment_completion_rate",
    "study_hours_per_day",
    "self_study_hours",
    "online_learning_hours",
    "sleep_hours",
    "daily_screen_time",
    "physical_activity_hours",
    "stress_level",
    "online_course_hours",
    "time_management_score",
    "exam_anxiety_level",
    "exam_score",
]


def _numeric_stats(series: pd.Series) -> dict:
    clean = pd.to_numeric(series, errors="coerce").dropna()
    return {
        "count": int(len(clean)),
        "mean": round(float(clean.mean()), 4),
        "median": round(float(clean.median()), 4),
        "std": round(float(clean.std()), 4),
    }


def transform_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Clean validated DataFrame, engineer analytical features, and compute impact metrics."""
    df = df.copy()
    initial_rows = int(len(df))

    # Defensive deduplication by primary key
    df = df.drop_duplicates(subset=["student_id"], keep="first").reset_index(drop=True)
    duplicates_removed = initial_rows - int(len(df))

    # Track rows that would be lost if naive dropna() were applied
    core_cols = [c for c in df.columns if not c.startswith("_")]
    rows_with_any_null = int(df[core_cols].isna().any(axis=1).sum())
    df["had_missing_data"] = df[core_cols].isna().any(axis=1).astype("int64")

    # Capture pre-imputation stats for numeric columns
    before_stats = {col: _numeric_stats(df[col]) for col in NUMERIC_IMPUTE_COLS}

    # 1. Strip whitespace on string columns
    object_cols = df.select_dtypes(include=["object"]).columns
    for col in object_cols:
        mask = df[col].notna()
        df.loc[mask, col] = df.loc[mask, col].astype(str).str.strip()

    # 2. Restore literal "None" in device_availability (parsed as NaN by pandas)
    device_restored = int(df["device_availability"].isna().sum())
    df["device_availability"] = df["device_availability"].fillna("None")

    # 3. Fill categorical missing values with "Unknown"
    cat_filled = {}
    for col in CATEGORICAL_UNKNOWN_COLS:
        missing_count = int(df[col].isna().sum())
        df[col] = df[col].fillna("Unknown")
        cat_filled[col] = missing_count

    # 4. Impute numeric missing values with median
    medians_used = {}
    for col in NUMERIC_IMPUTE_COLS:
        numeric_series = pd.to_numeric(df[col], errors="coerce")
        median_val = float(numeric_series.median())
        df[col] = numeric_series.fillna(median_val)
        medians_used[col] = round(median_val, 4)

    after_stats = {col: _numeric_stats(df[col]) for col in NUMERIC_IMPUTE_COLS}

    # 5. Enforce strict data types
    for col in INT_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").round().astype("int64")
    for col in FLOAT_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").astype("float64")

    # 6. Feature engineering
    df["question_accuracy_pct"] = (
        (df["questions_correct"] / df["questions_attempted"].replace(0, pd.NA)) * 100.0
    ).fillna(0.0).round(2)

    df["total_digital_study_hours"] = (
        df["online_learning_hours"] + df["online_course_hours"]
    ).round(2)

    df["study_to_screen_ratio"] = (
        df["study_hours_per_day"] / (df["daily_screen_time"] + 0.1)
    ).round(4)

    df["score_improvement"] = (df["exam_score"] - df["previous_exam_score"]).round(2)
    df["is_pass"] = (df["pass_status"] == "Pass").astype("int64")

    impact_report = {
        "transformed_at": datetime.now(timezone.utc).isoformat(),
        "initial_rows": initial_rows,
        "final_rows": int(len(df)),
        "duplicates_removed": duplicates_removed,
        "rows_preserved_vs_dropna": rows_with_any_null,
        "rows_preserved_pct": round((rows_with_any_null / len(df)) * 100, 2) if len(df) else 0.0,
        "device_availability_restored_to_none": device_restored,
        "categorical_filled_with_unknown": cat_filled,
        "numeric_medians_used": medians_used,
        "numeric_imputation_impact": {
            col: {"before": before_stats[col], "after": after_stats[col]}
            for col in NUMERIC_IMPUTE_COLS
        },
        "engineered_features": [
            "question_accuracy_pct",
            "total_digital_study_hours",
            "study_to_screen_ratio",
            "score_improvement",
            "is_pass",
            "had_missing_data",
        ],
    }

    return df, impact_report


def run_transformation(
    validated_path: Path = DEFAULT_VALIDATED_PATH,
    cleaned_path: Path = DEFAULT_CLEANED_PATH,
    impact_report_path: Path = DEFAULT_IMPACT_REPORT_PATH,
) -> dict:
    """Read validated Parquet, apply transformations, and save cleaned Parquet + impact report."""
    validated_path = Path(validated_path)
    cleaned_path = Path(cleaned_path)
    impact_report_path = Path(impact_report_path)

    if not validated_path.exists():
        raise FileNotFoundError(f"Validated Parquet not found: {validated_path}")

    df = pd.read_parquet(validated_path)
    cleaned_df, impact_report = transform_dataframe(df)

    cleaned_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = cleaned_path.with_suffix(".parquet.tmp")
    cleaned_df.to_parquet(tmp_path, index=False, engine="pyarrow")
    os.replace(tmp_path, cleaned_path)

    impact_report_path.parent.mkdir(parents=True, exist_ok=True)
    with impact_report_path.open("w", encoding="utf-8") as f:
        json.dump(impact_report, f, indent=2)

    logger.info(
        "Transformation complete: %d rows -> %s (preserved %d rows / %.2f%% vs dropna)",
        impact_report["final_rows"],
        cleaned_path,
        impact_report["rows_preserved_vs_dropna"],
        impact_report["rows_preserved_pct"],
    )
    return impact_report


if __name__ == "__main__":
    summary = run_transformation()
    print(json.dumps(summary, indent=2))