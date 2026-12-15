"""Modular CSV-to-Parquet ingestion with SHA-256 watermarking and lineage metadata."""

from __future__ import annotations

import hashlib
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

DEFAULT_SOURCE_PATH = Path("data/source/student_exam_performance.csv")
DEFAULT_RAW_OUTPUT_PATH = Path("data/raw/student_exam_performance_raw.parquet")
DEFAULT_WATERMARK_PATH = Path("data/raw/_watermark.json")


def compute_file_sha256(file_path: Path, chunk_size: int = 8192) -> str:
    """Compute SHA-256 checksum of a file for incremental/idempotent watermarking."""
    sha256 = hashlib.sha256()
    with file_path.open("rb") as f:
        while chunk := f.read(chunk_size):
            sha256.update(chunk)
    return sha256.hexdigest()


def load_watermark(watermark_path: Path) -> dict | None:
    """Load previous ingestion watermark metadata if present."""
    if not watermark_path.exists():
        return None
    with watermark_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_watermark(watermark_path: Path, metadata: dict) -> None:
    """Atomically persist watermark metadata."""
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = watermark_path.with_suffix(".json.tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(metadata, f, indent=2)
    os.replace(tmp_path, watermark_path)


def ingest_csv_to_parquet(
    source_path: Path = DEFAULT_SOURCE_PATH,
    raw_output_path: Path = DEFAULT_RAW_OUTPUT_PATH,
    watermark_path: Path = DEFAULT_WATERMARK_PATH,
    force: bool = False,
) -> dict:
    """Ingest raw CSV into Parquet format with watermark check and lineage columns."""
    source_path = Path(source_path)
    raw_output_path = Path(raw_output_path)
    watermark_path = Path(watermark_path)

    if not source_path.exists():
        raise FileNotFoundError(f"Source CSV not found: {source_path}")

    source_sha256 = compute_file_sha256(source_path)
    previous_wm = load_watermark(watermark_path)

    if (
        not force
        and previous_wm is not None
        and previous_wm.get("source_sha256") == source_sha256
        and raw_output_path.exists()
    ):
        logger.info(
            "Source file unchanged (sha256=%s...). Skipping ingestion (idempotent).",
            source_sha256[:12],
        )
        return {
            **previous_wm,
            "status": "skipped",
            "reason": "source_unchanged",
        }

    logger.info("Reading source CSV from %s", source_path)
    df = pd.read_csv(source_path, low_memory=False)
    if df.empty:
        raise ValueError(f"Source CSV is empty: {source_path}")

    ingested_at = datetime.now(timezone.utc).isoformat()
    df["_ingested_at"] = ingested_at
    df["_source_file"] = source_path.name

    raw_output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_parquet = raw_output_path.with_suffix(".parquet.tmp")
    df.to_parquet(tmp_parquet, index=False, engine="pyarrow")
    os.replace(tmp_parquet, raw_output_path)

    metadata = {
        "status": "ingested",
        "source_file": str(source_path),
        "raw_output_path": str(raw_output_path),
        "source_sha256": source_sha256,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "ingested_at": ingested_at,
    }
    save_watermark(watermark_path, metadata)
    logger.info(
        "Ingested %d rows (%d columns) -> %s",
        metadata["row_count"],
        metadata["column_count"],
        raw_output_path,
    )
    return metadata


if __name__ == "__main__":
    result = ingest_csv_to_parquet()
    print(json.dumps(result, indent=2))