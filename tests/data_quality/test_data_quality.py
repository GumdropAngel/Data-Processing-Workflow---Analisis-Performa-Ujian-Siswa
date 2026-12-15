"""Automated data quality tests validating contract rules and quarantine logic."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.ingest import ingest_csv_to_parquet
from src.validation.validate import load_contract, validate_raw_data, validate_schema

SAMPLE_CSV = Path("data/sample/student_exam_performance_sample.csv")
CONTRACT_PATH = Path("src/validation/data_contract.json")


def test_sample_data_passes_data_contract(tmp_path: Path) -> None:
    raw_out = tmp_path / "raw.parquet"
    ingest_csv_to_parquet(SAMPLE_CSV, raw_out, tmp_path / "_wm.json")

    report = validate_raw_data(
        raw_path=raw_out,
        valid_output_path=tmp_path / "valid.parquet",
        quarantine_output_path=tmp_path / "quarantine.parquet",
        report_path=tmp_path / "validation_report.json",
        contract_path=CONTRACT_PATH,
    )
    assert report["total_rows"] == 100
    assert report["valid_rows"] == 100
    assert report["quarantined_rows"] == 0
    assert report["invalid_ratio"] == 0.0


def test_minor_invalid_rows_routed_to_quarantine(tmp_path: Path) -> None:
    df = pd.read_csv(SAMPLE_CSV)
    # 2% invalid (< 5% threshold) -> should succeed and quarantine 2 rows
    df.loc[0, "exam_score"] = 140.0
    df.loc[1, "questions_correct"] = 999

    raw_out = tmp_path / "raw_minor_bad.parquet"
    df.to_parquet(raw_out, index=False)

    quarantine_out = tmp_path / "quarantine.parquet"
    report = validate_raw_data(
        raw_path=raw_out,
        valid_output_path=tmp_path / "valid.parquet",
        quarantine_output_path=quarantine_out,
        report_path=tmp_path / "report.json",
        contract_path=CONTRACT_PATH,
    )
    assert report["valid_rows"] == 98
    assert report["quarantined_rows"] == 2

    q_df = pd.read_parquet(quarantine_out)
    assert len(q_df) == 2
    assert "out_of_range_exam_score" in q_df.loc[0, "quarantine_reason"]
    assert "questions_correct_gt_attempted" in q_df.loc[1, "quarantine_reason"]


def test_corrupted_batch_exceeding_threshold_triggers_quality_gate(tmp_path: Path) -> None:
    df = pd.read_csv(SAMPLE_CSV)
    # 10% invalid (> 5% threshold) -> must fail quality gate
    df.loc[:9, "exam_score"] = 200.0
    df.loc[:9, "pass_status"] = "INVALID"

    raw_out = tmp_path / "raw_corrupted.parquet"
    df.to_parquet(raw_out, index=False)

    quarantine_out = tmp_path / "quarantine.parquet"
    with pytest.raises(ValueError, match="Data quality gate failed"):
        validate_raw_data(
            raw_path=raw_out,
            valid_output_path=tmp_path / "valid.parquet",
            quarantine_output_path=quarantine_out,
            report_path=tmp_path / "report.json",
            contract_path=CONTRACT_PATH,
        )

    # Quarantine file must still be persisted for auditing
    q_df = pd.read_parquet(quarantine_out)
    assert len(q_df) == 10


def test_missing_required_column_detected() -> None:
    contract = load_contract(CONTRACT_PATH)
    df = pd.read_csv(SAMPLE_CSV).drop(columns=["exam_score"])
    missing = validate_schema(df, contract)
    assert missing == ["exam_score"]