# Arsitektur Sistem & Aliran Data

## 1. Diagram Arsitektur End-to-End

```mermaid
flowchart LR
    A["Raw CSV Source<br/>(student_exam_performance.csv<br/>100.000 baris, 44 kolom)"] --> B["Task 1: Ingestion<br/>CSV -> Parquet + SHA-256 Watermark<br/>(data/raw/)"]
    B --> C["Task 2: Data Quality Gate<br/>Data Contract Validation<br/>(max_invalid_ratio = 5%)"]
    C -- "Invalid Rows" --> Q["Quarantine Zone<br/>(data/quarantine/*.parquet + reason)"]
    C -- "Valid Rows" --> D["Task 3: Cleaning & Transformation<br/>Imputasi, Standardisasi, Feature Eng.<br/>(data/staging/)"]
    D --> E["Task 4: Star Schema Loader<br/>Atomic COPY -> PostgreSQL DW<br/>(dw.dim_* & dw.fact_exam_performance)"]
    E --> F["Task 5: Post-Load DW Quality Check<br/>SQL Assertions pada Star Schema"]
    F --> G["Task 6: Analytics & ML<br/>EDA, 4 Grafik PNG & Model Regresi<br/>dari dw.vw_student_analytics"]
    G --> H["Task 7: Lineage Summary<br/>(reports/pipeline_lineage.jsonl)"]
    C -. "Jika Gagal (>5%)" .-> AL["Monitoring & Alerting<br/>on_failure_callback -> pipeline_alerts.jsonl<br/>+ Optional Webhook"]
```

## 2. Model Dimensional (Star Schema di PostgreSQL `student_dw`)

```mermaid
erDiagram
    FACT_EXAM_PERFORMANCE {
        int fact_id PK
        int student_key FK
        int study_profile_key FK
        int lifestyle_key FK
        int exam_outcome_key FK
        float previous_exam_score
        float previous_gpa
        float attendance_percentage
        float study_hours_per_day
        float exam_score
        float question_accuracy_pct
        float score_improvement
        int is_pass
        timestamptz loaded_at
    }
    DIM_STUDENT {
        int student_key PK
        string student_id
        int age
        string gender
        string education_level
        string school_type
        string family_income
        string parent_education
        string urban_rural
    }
    DIM_STUDY_PROFILE {
        int study_profile_key PK
        string class_participation
        int private_tuition
        string study_consistency
        string study_environment
        string study_method
        string revision_frequency
        string notes_quality
    }
    DIM_LIFESTYLE_DIGITAL {
        int lifestyle_key PK
        string sleep_quality
        string break_frequency
        string motivation_level
        int internet_access
        string device_availability
        string educational_app_usage
    }
    DIM_EXAM_OUTCOME {
        int exam_outcome_key PK
        string exam_difficulty
        string performance_grade
        string pass_status
        string performance_level
    }

    DIM_STUDENT ||--o{ FACT_EXAM_PERFORMANCE : "student_key"
    DIM_STUDY_PROFILE ||--o{ FACT_EXAM_PERFORMANCE : "study_profile_key"
    DIM_LIFESTYLE_DIGITAL ||--o{ FACT_EXAM_PERFORMANCE : "lifestyle_key"
    DIM_EXAM_OUTCOME ||--o{ FACT_EXAM_PERFORMANCE : "exam_outcome_key"
```

## 3. Alur CI/CD & Deployment (Git → GitHub Actions → Docker Compose)

```mermaid
flowchart LR
    DEV["Developer Commit & Push<br/>ke branch main / PR"] --> GH["GitHub Actions CI<br/>(.github/workflows/ci.yml)"]
    GH --> LINT["1. Ruff Linter<br/>(ruff check src dags tests)"]
    LINT --> DC["2. Validasi Docker Compose<br/>(docker compose config)"]
    DC --> TEST["3. Pytest Suite<br/>(Unit + Data Quality + DAG Tests)"]
    TEST -- "Lulus (Hijau)" --> DEPLOY["Reproducible Deployment<br/>(docker compose up -d --build)"]
```