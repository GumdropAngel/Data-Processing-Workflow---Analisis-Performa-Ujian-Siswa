"""Traceable EDA, visualizations, and leak-free ML modeling from PostgreSQL Star Schema."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.inspection import permutation_importance
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, r2_score, root_mean_squared_error
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sqlalchemy import create_engine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_FIGURES_DIR = PROJECT_ROOT / "reports" / "figures"
DEFAULT_SUMMARY_PATH = PROJECT_ROOT / "reports" / "analytics_summary.json"

NUMERIC_FEATURES = [
    "age",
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
    "time_management_score",
    "exam_anxiety_level",
    "private_tuition",
    "internet_access",
    "total_digital_study_hours",
    "study_to_screen_ratio",
]

CATEGORICAL_FEATURES = [
    "gender",
    "education_level",
    "school_type",
    "family_income",
    "parent_education",
    "urban_rural",
    "class_participation",
    "study_consistency",
    "study_environment",
    "study_method",
    "revision_frequency",
    "notes_quality",
    "sleep_quality",
    "break_frequency",
    "motivation_level",
    "device_availability",
    "educational_app_usage",
    "exam_difficulty",
]

TARGET_COL = "exam_score"


def load_analytics_dataframe() -> pd.DataFrame:
    """Query analytical view directly from PostgreSQL Data Warehouse."""
    host = os.getenv("DW_HOST", "postgres-dw")
    port = os.getenv("DW_PORT", "5432")
    dbname = os.getenv("DW_DB_NAME", "student_dw")
    user = os.getenv("DW_USER", "dw_user")
    password = os.getenv("DW_PASSWORD", "dw_password")

    engine = create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}")
    try:
        with engine.connect() as conn:
            df = pd.read_sql("SELECT * FROM dw.vw_student_analytics;", conn)
    finally:
        engine.dispose()

    logger.info("Loaded %d rows from dw.vw_student_analytics", len(df))
    return df


def generate_eda_charts(df: pd.DataFrame, figures_dir: Path) -> dict:
    """Generate and save EDA charts, returning structured summary statistics."""
    figures_dir.mkdir(parents=True, exist_ok=True)
    sns.set_theme(style="whitegrid")

    # Chart 1: Exam score distribution & boxplot by exam_difficulty
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    sns.histplot(df["exam_score"], bins=35, kde=True, color="#2563EB", ax=axes[0])
    axes[0].axvline(df["exam_score"].mean(), color="#DC2626", linestyle="--", label=f"Mean: {df['exam_score'].mean():.2f}")
    axes[0].axvline(50.0, color="#16A34A", linestyle=":", label="Pass Threshold (~50)")
    axes[0].set_title("Distribusi Skor Ujian (exam_score)")
    axes[0].set_xlabel("Exam Score")
    axes[0].set_ylabel("Jumlah Siswa")
    axes[0].legend()

    order_diff = ["Easy", "Medium", "Hard"]
    sns.boxplot(
        data=df,
        x="exam_difficulty",
        y="exam_score",
        order=order_diff,
        hue="exam_difficulty",
        palette="Blues",
        legend=False,
        ax=axes[1],
    )
    axes[1].set_title("Skor Ujian Berdasarkan Tingkat Kesulitan")
    axes[1].set_xlabel("Exam Difficulty")
    axes[1].set_ylabel("Exam Score")
    fig.tight_layout()
    fig.savefig(figures_dir / "01_exam_score_distribution.png", dpi=150)
    plt.close(fig)

    # Chart 2: Top 12 numeric correlations with exam_score
    corr_series = df[NUMERIC_FEATURES + [TARGET_COL]].corr(numeric_only=True)[TARGET_COL].drop(TARGET_COL)
    top_corr = corr_series.reindex(corr_series.abs().sort_values(ascending=False).index).head(12)
    top_corr_sorted = top_corr.sort_values()

    fig, ax = plt.subplots(figsize=(9, 6))
    colors = ["#DC2626" if v < 0 else "#2563EB" for v in top_corr_sorted.values]
    ax.barh(top_corr_sorted.index, top_corr_sorted.values, color=colors)
    ax.axvline(0, color="#334155", linewidth=0.9)
    ax.set_title("Top 12 Fitur Numerik Berkorelasi dengan Exam Score")
    ax.set_xlabel("Korelasi Pearson (r)")
    fig.tight_layout()
    fig.savefig(figures_dir / "02_top_correlations.png", dpi=150)
    plt.close(fig)

    # Chart 3: Pass rate by study_environment, study_consistency, device_availability
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.8))
    group_specs = [
        ("study_environment", "Lingkungan Belajar"),
        ("study_consistency", "Konsistensi Belajar"),
        ("device_availability", "Ketersediaan Perangkat"),
    ]
    group_summaries = {}
    for ax, (col, label) in zip(axes, group_specs):
        grp = (
            df.groupby(col, as_index=False)
            .agg(students=("student_id", "count"), avg_score=("exam_score", "mean"), pass_rate_pct=("is_pass", lambda s: s.mean() * 100))
            .sort_values("pass_rate_pct", ascending=False)
        )
        group_summaries[col] = grp.round(2).to_dict(orient="records")
        ax.bar(grp[col], grp["pass_rate_pct"], color="#0D9488")
        ax.set_ylim(0, 100)
        ax.set_title(f"Pass Rate (%) vs {label}")
        ax.set_ylabel("Pass Rate (%)")
        ax.tick_params(axis="x", rotation=20)
        for idx, val in enumerate(grp["pass_rate_pct"]):
            ax.text(idx, val + 1.5, f"{val:.1f}%", ha="center", fontsize=9)

    fig.tight_layout()
    fig.savefig(figures_dir / "03_pass_rate_by_factors.png", dpi=150)
    plt.close(fig)

    diff_summary = (
        df.groupby("exam_difficulty", as_index=False)
        .agg(students=("student_id", "count"), avg_score=("exam_score", "mean"), pass_rate_pct=("is_pass", lambda s: s.mean() * 100))
        .round(2)
        .to_dict(orient="records")
    )

    return {
        "overall_mean_score": round(float(df["exam_score"].mean()), 2),
        "overall_median_score": round(float(df["exam_score"].median()), 2),
        "overall_std_score": round(float(df["exam_score"].std()), 2),
        "overall_pass_rate_pct": round(float(df["is_pass"].mean() * 100), 2),
        "by_exam_difficulty": diff_summary,
        "by_key_factors": group_summaries,
        "top_correlations": {k: round(float(v), 4) for k, v in top_corr.items()},
    }


def train_and_evaluate_models(df: pd.DataFrame, figures_dir: Path) -> dict:
    """Train leak-free Ridge and HistGradientBoosting models and plot evaluation + importance."""
    features = NUMERIC_FEATURES + CATEGORICAL_FEATURES
    X = df[features]
    y = df[TARGET_COL]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    preprocessor = ColumnTransformer(
        transformers=[
            ("num", StandardScaler(), NUMERIC_FEATURES),
            ("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), CATEGORICAL_FEATURES),
        ]
    )

    models = {
        "ridge_regression": Pipeline(
            steps=[
                ("preprocessor", preprocessor),
                ("model", Ridge(alpha=1.0)),
            ]
        ),
        "hist_gradient_boosting": Pipeline(
            steps=[
                ("preprocessor", preprocessor),
                (
                    "model",
                    HistGradientBoostingRegressor(
                        max_iter=150,
                        max_depth=8,
                        learning_rate=0.08,
                        random_state=42,
                    ),
                ),
            ]
        ),
    }

    metrics = {}
    predictions = {}
    fitted_models = {}

    for name, pipe in models.items():
        logger.info("Training model: %s", name)
        pipe.fit(X_train, y_train)
        y_pred = np.clip(pipe.predict(X_test), 0.0, 100.0)
        metrics[name] = {
            "mae": round(float(mean_absolute_error(y_test, y_pred)), 4),
            "rmse": round(float(root_mean_squared_error(y_test, y_pred)), 4),
            "r2": round(float(r2_score(y_test, y_pred)), 4),
        }
        predictions[name] = y_pred
        fitted_models[name] = pipe
        logger.info("Model %s -> %s", name, metrics[name])

    best_model_name = max(metrics, key=lambda m: metrics[m]["r2"])
    best_pipe = fitted_models[best_model_name]
    best_pred = predictions[best_model_name]

    # Permutation importance on 3,000-row test sample (fast & interpretable by original feature)
    sample_size = min(3000, len(X_test))
    X_sample = X_test.sample(n=sample_size, random_state=42)
    y_sample = y_test.loc[X_sample.index]

    perm = permutation_importance(
        best_pipe,
        X_sample,
        y_sample,
        n_repeats=3,
        random_state=42,
        scoring="r2",
    )
    importance_df = (
        pd.DataFrame(
            {
                "feature": features,
                "importance_mean": perm.importances_mean,
                "importance_std": perm.importances_std,
            }
        )
        .sort_values("importance_mean", ascending=False)
        .reset_index(drop=True)
    )

    # Chart 4: Actual vs Predicted + Top 12 Feature Importance
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.5))

    plot_idx = np.random.default_rng(42).choice(len(y_test), size=min(4000, len(y_test)), replace=False)
    y_actual_sub = y_test.iloc[plot_idx]
    y_pred_sub = best_pred[plot_idx]
    axes[0].scatter(y_actual_sub, y_pred_sub, alpha=0.25, s=12, color="#2563EB")
    axes[0].plot([0, 100], [0, 100], color="#DC2626", linestyle="--", linewidth=1.5, label="Ideal (y = x)")
    axes[0].set_title(f"Actual vs Predicted ({best_model_name}, R²={metrics[best_model_name]['r2']:.3f})")
    axes[0].set_xlabel("Actual Exam Score")
    axes[0].set_ylabel("Predicted Exam Score")
    axes[0].legend()

    top_imp = importance_df.head(12).iloc[::-1]
    axes[1].barh(top_imp["feature"], top_imp["importance_mean"], color="#7C3AED")
    axes[1].set_title("Top 12 Feature Importance (Permutation R² Drop)")
    axes[1].set_xlabel("Penurunan R² saat Fitur Diacak")

    fig.tight_layout()
    fig.savefig(figures_dir / "04_model_evaluation_and_importance.png", dpi=150)
    plt.close(fig)

    return {
        "train_rows": int(len(X_train)),
        "test_rows": int(len(X_test)),
        "feature_count": len(features),
        "leakage_excluded_columns": [
            "questions_attempted",
            "questions_correct",
            "question_accuracy_pct",
            "score_improvement",
            "performance_grade",
            "pass_status",
            "performance_level",
            "is_pass",
        ],
        "models": metrics,
        "best_model": best_model_name,
        "top_15_feature_importance": importance_df.head(15).round(5).to_dict(orient="records"),
    }


def run_analytics_pipeline(
    figures_dir: Path = DEFAULT_FIGURES_DIR,
    summary_path: Path = DEFAULT_SUMMARY_PATH,
) -> dict:
    """Execute end-to-end EDA, visualization, and ML evaluation directly from PostgreSQL DW."""
    df = load_analytics_dataframe()
    eda_summary = generate_eda_charts(df, Path(figures_dir))
    ml_summary = train_and_evaluate_models(df, Path(figures_dir))

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "data_source": "postgresql://student_dw/dw.vw_student_analytics",
        "total_records_analyzed": int(len(df)),
        "eda": eda_summary,
        "modeling": ml_summary,
        "generated_figures": [
            "reports/figures/01_exam_score_distribution.png",
            "reports/figures/02_top_correlations.png",
            "reports/figures/03_pass_rate_by_factors.png",
            "reports/figures/04_model_evaluation_and_importance.png",
        ],
    }

    summary_path = Path(summary_path)
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    with summary_path.open("w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    logger.info("Analytics summary saved -> %s", summary_path)
    return summary


if __name__ == "__main__":
    result = run_analytics_pipeline()
    print(json.dumps(result["modeling"]["models"], indent=2))
    print("Best model:", result["modeling"]["best_model"])