"""DAG integrity, dependency, schedule, and alerting configuration tests."""

from __future__ import annotations

from pathlib import Path

from airflow.models import DagBag

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _load_dag_bag() -> DagBag:
    return DagBag(dag_folder=str(PROJECT_ROOT / "dags"), include_examples=False)


def test_dag_loads_without_import_errors() -> None:
    dag_bag = _load_dag_bag()
    assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"
    assert "student_exam_performance_pipeline" in dag_bag.dags


def test_dag_tasks_and_dependency_order() -> None:
    dag_bag = _load_dag_bag()
    dag = dag_bag.get_dag("student_exam_performance_pipeline")

    expected_chain = [
        "ingest_raw_data",
        "validate_and_quarantine",
        "transform_and_clean",
        "load_star_schema",
        "verify_dw_quality",
        "run_analytics_and_model",
        "record_lineage_summary",
    ]
    assert set(dag.task_ids) == set(expected_chain)

    for upstream, downstream in zip(expected_chain, expected_chain[1:]):
        task = dag.get_task(upstream)
        assert downstream in task.downstream_task_ids


def test_dag_schedule_retry_and_alerting() -> None:
    dag_bag = _load_dag_bag()
    dag = dag_bag.get_dag("student_exam_performance_pipeline")

    assert dag.catchup is False
    assert dag.schedule_interval == "@daily"
    assert dag.default_args.get("retries", 0) >= 1
    assert dag.default_args.get("on_failure_callback") is not None