"""Data contract validation and quarantine routing."""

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

DEFAULT_RAW_PATH = Path("data/raw/student_exam_performance_raw.parquet")
DEFAULT_VALID_OUTPUT_PATH = Path("data/staging/student_exam_performance_validated.parquet")
DEFAULT_QUARANTINE_OUTPUT_PATH = Path("data/quarantine/student_exam_performance_quarantine.parquet")
DEFAULT_REPORT_PATH = Path("reports/validation_report.json")
DEFAULT_CONTRACT_PATH = Path("src/validation/data_contract.json")


def load_contract(contract_path: Path = DEFAULT_CONTRACT_PATH) -> dict:
    """Load data contract JSON."""
    with Path(contract_path).open("r", encoding="utf-8") as f:
        return json.load(f)


def validate_schema(df: pd.DataFrame, contract: dict) -> list[str]:
    """Return list of required columns missing from the DataFrame."""
    required = set(contract["required_columns"])
    present = set(df.columns)
    return sorted(required - present)


def evaluate_row_rules(df: pd.DataFrame, contract: dict) -> pd.Series:
    """Evaluate row-level contract rules and return semicolon-separated reasons per row."""
    reasons = pd.Series("", index=df.index, dtype="object")

    def add_reason(mask: pd.Series, message: str) -> None:
        nonlocal reasons
        mask = mask.fillna(False)
        if mask.any():
            reasons = reasons.where(
                ~mask,
                reasons.where(reasons == "", reasons + "; ") + message,
            )

    # 1. Non-null critical columns
    for col in contract.get("non_null_critical_columns", []):
        is_missing = df[col].isna()
        if df[col].dtype == "object":
            is_missing = is_missing | (df[col].astype(str).str.strip() == "")
        add_reason(is_missing, f"null_critical_{col}")

    # 2. Primary key uniqueness
    pk = contract.get("primary_key")
    if pk and pk in df.columns:
        dup_mask = df[pk].notna() & df[pk].duplicated(keep="first")
        add_reason(dup_mask, f"duplicate_{pk}")

    # 3. Numeric type and range checks (nulls in non-critical cols are handled in cleaning)
    for col, bounds in contract.get("numeric_ranges", {}).items():
        min_val, max_val = bounds
        numeric = pd.to_numeric(df[col], errors="coerce")
        invalid_type = df[col].notna() & numeric.isna()
        out_of_range = numeric.notna() & ((numeric < min_val) | (numeric > max_val))
        add_reason(invalid_type, f"invalid_numeric_{col}")
        add_reason(out_of_range, f"out_of_range_{col}")

    # 4. Allowed categorical/binary values
    for col, allowed in contract.get("allowed_values", {}).items():
        invalid_val = df[col].notna() & (~df[col].isin(allowed))
        add_reason(invalid_val, f"invalid_value_{col}")

    # 5. Cross-column business rule: questions_correct <= questions_attempted
    attempted = pd.to_numeric(df["questions_attempted"], errors="coerce")
    correct = pd.to_numeric(df["questions_correct"], errors="coerce")
    cross_invalid = attempted.notna() & correct.notna() & (correct > attempted)
    add_reason(cross_invalid, "questions_correct_gt_attempted")

    return reasons


def _atomic_to_parquet(df: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(".parquet.tmp")
    df.to_parquet(tmp_path, index=False, engine="pyarrow")
    os.replace(tmp_path, output_path)


def validate_raw_data(
    raw_path: Path = DEFAULT_RAW_PATH,
    valid_output_path: Path = DEFAULT_VALID_OUTPUT_PATH,
    quarantine_output_path: Path = DEFAULT_QUARANTINE_OUTPUT_PATH,
    report_path: Path = DEFAULT_REPORT_PATH,
    contract_path: Path = DEFAULT_CONTRACT_PATH,
) -> dict:
    """Validate raw Parquet against the data contract and route invalid rows to quarantine."""
    raw_path = Path(raw_path)
    valid_output_path = Path(valid_output_path)
    quarantine_output_path = Path(quarantine_output_path)
    report_path = Path(report_path)

    if not raw_path.exists():
        raise FileNotFoundError(f"Raw Parquet not found: {raw_path}")

    contract = load_contract(contract_path)
    df = pd.read_parquet(raw_path)

    missing_cols = validate_schema(df, contract)
    if missing_cols:
        raise ValueError(f"Schema contract violation — missing columns: {missing_cols}")

    reasons = evaluate_row_rules(df, contract)
    invalid_mask = reasons != ""

    valid_df = df.loc[~invalid_mask].copy()
    quarantine_df = df.loc[invalid_mask].copy()
    validated_at = datetime.now(timezone.utc).isoformat()

    quarantine_df["quarantine_reason"] = reasons.loc[invalid_mask]
    quarantine_df["quarantined_at"] = validated_at

    _atomic_to_parquet(valid_df, valid_output_path)
    _atomic_to_parquet(quarantine_df, quarantine_output_path)

    total_rows = int(len(df))
    valid_rows = int(len(valid_df))
    quarantined_rows = int(len(quarantine_df))
    invalid_ratio = quarantined_rows / total_rows if total_rows > 0 else 0.0

    missing_summary = {
        col: int(df[col].isna().sum())
        for col in contract["required_columns"]
        if int(df[col].isna().sum()) > 0
    }

    reason_counts = (
        quarantine_df["quarantine_reason"].value_counts().to_dict()
        if quarantined_rows > 0
        else {}
    )

    report = {
        "contract_version": contract["contract_version"],
        "validated_at": validated_at,
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "quarantined_rows": quarantined_rows,
        "invalid_ratio": round(invalid_ratio, 6),
        "max_invalid_ratio": contract["max_invalid_ratio"],
        "quarantine_reason_breakdown": reason_counts,
        "missing_values_in_raw": missing_summary,
    }

    report_path.parent.mkdir(parents=True, exist_ok=True)
    with report_path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    logger.info(
        "Validation complete: total=%d, valid=%d, quarantined=%d (%.4f%%)",
        total_rows,
        valid_rows,
        quarantined_rows,
        invalid_ratio * 100,
    )

    if invalid_ratio > contract["max_invalid_ratio"]:
        raise ValueError(
            f"Data quality gate failed: invalid_ratio={invalid_ratio:.4f} "
            f"exceeds max_invalid_ratio={contract['max_invalid_ratio']:.4f}"
        )

    return report


if __name__ == "__main__":
    summary = validate_raw_data()
    print(json.dumps(summary, indent=2))