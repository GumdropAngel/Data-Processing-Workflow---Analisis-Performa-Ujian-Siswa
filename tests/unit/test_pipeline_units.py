"""Unit tests for ingestion, transformation, and Star Schema modeling."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.ingest import ingest_csv_to_parquet
from src.modeling.load_star_schema import build_star_schema_tables
from src.transformation.transform import transform_dataframe

SAMPLE_CSV = Path("data/sample/student_exam_performance_sample.csv")


def test_ingest_csv_to_parquet_and_idempotency(tmp_path: Path) -> None:
    raw_out = tmp_path / "raw.parquet"
    wm_path = tmp_path / "_watermark.json"

    first = ingest_csv_to_parquet(
        source_path=SAMPLE_CSV,
        raw_output_path=raw_out,
        watermark_path=wm_path,
        force=False,
    )
    assert first["status"] == "ingested"
    assert first["row_count"] == 100
    assert raw_out.exists()

    df = pd.read_parquet(raw_out)
    assert len(df) == 100
    assert "_ingested_at" in df.columns
    assert "_source_file" in df.columns

    # Re-run without changes -> must be idempotent (skipped)
    second = ingest_csv_to_parquet(
        source_path=SAMPLE_CSV,
        raw_output_path=raw_out,
        watermark_path=wm_path,
        force=False,
    )
    assert second["status"] == "skipped"
    assert second["reason"] == "source_unchanged"


def test_ingest_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        ingest_csv_to_parquet(
            source_path=tmp_path / "does_not_exist.csv",
            raw_output_path=tmp_path / "raw.parquet",
            watermark_path=tmp_path / "_watermark.json",
        )


def test_transform_handles_missing_duplicates_and_features() -> None:
    df = pd.read_csv(SAMPLE_CSV)
    # Inject duplicate + missing values
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    df.loc[0, "previous_gpa"] = None
    df.loc[1, "parent_education"] = None
    df.loc[2, "device_availability"] = None

    cleaned, report = transform_dataframe(df)

    assert report["duplicates_removed"] == 1
    assert report["final_rows"] == 100
    assert cleaned["previous_gpa"].isna().sum() == 0
    assert cleaned.loc[1, "parent_education"] == "Unknown"
    assert cleaned.loc[2, "device_availability"] == "None"

    expected_features = {
        "question_accuracy_pct",
        "total_digital_study_hours",
        "study_to_screen_ratio",
        "score_improvement",
        "is_pass",
        "had_missing_data",
    }
    assert expected_features.issubset(set(cleaned.columns))


def test_build_star_schema_referential_integrity() -> None:
    df = pd.read_csv(SAMPLE_CSV)
    cleaned, _ = transform_dataframe(df)
    tables = build_star_schema_tables(cleaned)

    assert set(tables.keys()) == {
        "dim_student",
        "dim_study_profile",
        "dim_lifestyle_digital",
        "dim_exam_outcome",
        "fact_exam_performance",
    }

    fact = tables["fact_exam_performance"]
    assert len(fact) == 100
    assert len(tables["dim_student"]) == 100

    # Every FK in fact must exist in its dimension PK
    assert set(fact["student_key"]).issubset(set(tables["dim_student"]["student_key"]))
    assert set(fact["study_profile_key"]).issubset(set(tables["dim_study_profile"]["study_profile_key"]))
    assert set(fact["lifestyle_key"]).issubset(set(tables["dim_lifestyle_digital"]["lifestyle_key"]))
    assert set(fact["exam_outcome_key"]).issubset(set(tables["dim_exam_outcome"]["exam_outcome_key"]))