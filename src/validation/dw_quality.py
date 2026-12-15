"""Post-load Data Quality checks directly against PostgreSQL Star Schema."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from src.modeling.load_star_schema import get_dw_connection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_DW_QUALITY_REPORT = Path("reports/dw_quality_check.json")


def run_dw_quality_checks(report_path: Path = DEFAULT_DW_QUALITY_REPORT) -> dict:
    """Execute SQL quality assertions on PostgreSQL Star Schema tables and view."""
    conn = get_dw_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dw.fact_exam_performance;")
            fact_count = int(cur.fetchone()[0])

            cur.execute("SELECT COUNT(*) FROM dw.dim_student;")
            dim_student_count = int(cur.fetchone()[0])

            cur.execute("SELECT COUNT(*) FROM dw.vw_student_analytics;")
            view_count = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COUNT(*) FROM dw.fact_exam_performance
                WHERE exam_score IS NULL
                   OR previous_exam_score IS NULL
                   OR attendance_percentage IS NULL
                   OR previous_gpa IS NULL
                   OR time_management_score IS NULL;
                """
            )
            null_critical_count = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COUNT(*) FROM dw.fact_exam_performance
                WHERE exam_score < 0 OR exam_score > 100
                   OR question_accuracy_pct < 0 OR question_accuracy_pct > 100;
                """
            )
            out_of_range_count = int(cur.fetchone()[0])
    finally:
        conn.close()

    checks = {
        "fact_not_empty": fact_count > 0,
        "fact_matches_dim_student": fact_count == dim_student_count,
        "view_join_lossless": view_count == fact_count,
        "no_null_critical_metrics": null_critical_count == 0,
        "valid_score_and_accuracy_ranges": out_of_range_count == 0,
    }
    all_passed = all(checks.values())

    report = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "fact_count": fact_count,
        "dim_student_count": dim_student_count,
        "view_count": view_count,
        "null_critical_count": null_critical_count,
        "out_of_range_count": out_of_range_count,
        "checks": checks,
        "all_passed": all_passed,
    }

    report_path = Path(report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with report_path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    logger.info("DW Quality Checks: all_passed=%s | %s", all_passed, checks)
    if not all_passed:
        failed = [k for k, v in checks.items() if not v]
        raise ValueError(f"PostgreSQL DW quality checks failed: {failed}")

    return report


if __name__ == "__main__":
    print(json.dumps(run_dw_quality_checks(), indent=2))