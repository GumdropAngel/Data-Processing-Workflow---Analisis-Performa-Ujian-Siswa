"""Failure alerting (structured log + optional webhook) and pipeline lineage logging."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ALERT_LOG_PATH = PROJECT_ROOT / "reports" / "pipeline_alerts.jsonl"
LINEAGE_LOG_PATH = PROJECT_ROOT / "reports" / "pipeline_lineage.jsonl"


def _append_jsonl(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, default=str) + "\n")


def send_webhook_notification(message: str) -> bool:
    """Send alert message to Discord/Slack webhook if ALERT_WEBHOOK_URL is configured."""
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        logger.info("ALERT_WEBHOOK_URL not set; alert recorded locally in %s", ALERT_LOG_PATH)
        return False

    try:
        response = requests.post(
            webhook_url,
            json={"content": message, "text": message},
            timeout=5,
        )
        response.raise_for_status()
        logger.info("Webhook alert delivered (status=%s)", response.status_code)
        return True
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to deliver webhook alert: %s", exc)
        return False


def notify_task_failure(context: dict) -> None:
    """Airflow on_failure_callback: log structured alert and send optional webhook."""
    ti = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    try_number = ti.try_number if ti else None
    exception = str(context.get("exception", "Unknown error"))
    log_url = ti.log_url if ti else ""

    alert_record = {
        "event": "TASK_FAILURE",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "try_number": try_number,
        "error": exception,
        "log_url": log_url,
    }
    _append_jsonl(ALERT_LOG_PATH, alert_record)

    alert_text = (
        f"[AIRFLOW ALERT] Task FAILED | dag={dag_id} | task={task_id} | "
        f"run_id={run_id} | error={exception}"
    )
    logger.error(alert_text)
    send_webhook_notification(alert_text)


def record_pipeline_lineage(
    dag_id: str,
    run_id: str,
    ingest_meta: dict,
    validation_meta: dict,
    transform_meta: dict,
    load_meta: dict,
    dq_meta: dict,
) -> dict:
    """Persist end-to-end lineage record after a successful pipeline run."""
    record = {
        "event": "PIPELINE_SUCCESS",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "dag_id": dag_id,
        "run_id": run_id,
        "source_file": ingest_meta.get("source_file"),
        "source_sha256": ingest_meta.get("source_sha256"),
        "ingest_status": ingest_meta.get("status"),
        "valid_rows": validation_meta.get("valid_rows"),
        "quarantined_rows": validation_meta.get("quarantined_rows"),
        "rows_preserved_vs_dropna": transform_meta.get("rows_preserved_vs_dropna"),
        "dw_row_counts": load_meta.get("row_counts"),
        "dw_quality_passed": dq_meta.get("all_passed"),
    }
    _append_jsonl(LINEAGE_LOG_PATH, record)
    logger.info("Pipeline lineage recorded -> %s", LINEAGE_LOG_PATH)
    return record