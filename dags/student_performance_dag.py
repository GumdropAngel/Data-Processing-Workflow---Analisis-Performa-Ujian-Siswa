"""Airflow DAG orchestrating the end-to-end Student Exam Performance pipeline."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from src.analytics.run_analytics import run_analytics_pipeline
from src.ingestion.ingest import ingest_csv_to_parquet
from src.modeling.load_star_schema import load_star_schema
from src.monitoring.alerts import notify_task_failure, record_pipeline_lineage
from src.transformation.transform import run_transformation
from src.validation.dw_quality import run_dw_quality_checks
from src.validation.validate import validate_raw_data

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
    "on_failure_callback": notify_task_failure,
}


def _task_ingest(**context) -> dict:
    params = context.get("params") or {}
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    source_rel = conf.get("source_path") or params.get(
        "source_path", "data/source/student_exam_performance.csv"
    )
    force = bool(conf.get("force_ingest", params.get("force_ingest", False)))

    source_path = Path(source_rel)
    if not source_path.is_absolute():
        source_path = PROJECT_ROOT / source_path

    return ingest_csv_to_parquet(
        source_path=source_path,
        raw_output_path=PROJECT_ROOT / "data/raw/student_exam_performance_raw.parquet",
        watermark_path=PROJECT_ROOT / "data/raw/_watermark.json",
        force=force,
    )


def _task_validate(**context) -> dict:
    return validate_raw_data(
        raw_path=PROJECT_ROOT / "data/raw/student_exam_performance_raw.parquet",
        valid_output_path=PROJECT_ROOT / "data/staging/student_exam_performance_validated.parquet",
        quarantine_output_path=PROJECT_ROOT / "data/quarantine/student_exam_performance_quarantine.parquet",
        report_path=PROJECT_ROOT / "reports/validation_report.json",
        contract_path=PROJECT_ROOT / "src/validation/data_contract.json",
    )


def _task_transform(**context) -> dict:
    return run_transformation(
        validated_path=PROJECT_ROOT / "data/staging/student_exam_performance_validated.parquet",
        cleaned_path=PROJECT_ROOT / "data/staging/student_exam_performance_cleaned.parquet",
        impact_report_path=PROJECT_ROOT / "reports/cleaning_impact_report.json",
    )


def _task_load_dw(**context) -> dict:
    return load_star_schema(
        cleaned_path=PROJECT_ROOT / "data/staging/student_exam_performance_cleaned.parquet",
        ddl_path=PROJECT_ROOT / "sql/star_schema.sql",
    )


def _task_verify_dw(**context) -> dict:
    return run_dw_quality_checks(
        report_path=PROJECT_ROOT / "reports/dw_quality_check.json",
    )


def _task_record_lineage(**context) -> dict:
    ti = context["ti"]
    return record_pipeline_lineage(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        ingest_meta=ti.xcom_pull(task_ids="ingest_raw_data") or {},
        validation_meta=ti.xcom_pull(task_ids="validate_and_quarantine") or {},
        transform_meta=ti.xcom_pull(task_ids="transform_and_clean") or {},
        load_meta=ti.xcom_pull(task_ids="load_star_schema") or {},
        dq_meta=ti.xcom_pull(task_ids="verify_dw_quality") or {},
    )

def _task_run_analytics(**context) -> dict:
    summary = run_analytics_pipeline(
        figures_dir=PROJECT_ROOT / "reports/figures",
        summary_path=PROJECT_ROOT / "reports/analytics_summary.json",
    )
    return {
        "best_model": summary["modeling"]["best_model"],
        "best_metrics": summary["modeling"]["models"][summary["modeling"]["best_model"]],
    }

with DAG(
    dag_id="student_exam_performance_pipeline",
    description="End-to-end batch data pipeline: CSV -> Parquet -> Quality Gate -> Cleaning -> PostgreSQL Star Schema",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    params={
        "source_path": Param(
            "data/source/student_exam_performance.csv",
            type="string",
            description="Path file CSV sumber (ganti ke data/sample/corrupted_batch.csv untuk simulasi gagal).",
        ),
        "force_ingest": Param(
            False,
            type="boolean",
            description="Centang untuk memaksa re-ingestion walau file tidak berubah.",
        ),
    },
    tags=["uas", "data-processing-workflow", "education"],
) as dag:
    ingest_raw_data = PythonOperator(
        task_id="ingest_raw_data",
        python_callable=_task_ingest,
    )

    validate_and_quarantine = PythonOperator(
        task_id="validate_and_quarantine",
        python_callable=_task_validate,
    )

    transform_and_clean = PythonOperator(
        task_id="transform_and_clean",
        python_callable=_task_transform,
    )

    load_star_schema_task = PythonOperator(
        task_id="load_star_schema",
        python_callable=_task_load_dw,
    )

    verify_dw_quality = PythonOperator(
        task_id="verify_dw_quality",
        python_callable=_task_verify_dw,
    )

    record_lineage_summary = PythonOperator(
        task_id="record_lineage_summary",
        python_callable=_task_record_lineage,
    )

    run_analytics_and_model = PythonOperator(
        task_id="run_analytics_and_model",
        python_callable=_task_run_analytics,
    )

    (
        ingest_raw_data
        >> validate_and_quarantine
        >> transform_and_clean
        >> load_star_schema_task
        >> verify_dw_quality
        >> run_analytics_and_model
        >> record_lineage_summary
    )
    