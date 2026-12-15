# End-to-End Data Processing Workflow: Student Exam Performance Analytics

Proyek Akhir (UAS) Mata Kuliah **Praktikum Data Processing Workflow**.  
Pipeline data *end-to-end* untuk mengolah 100.000 data performa ujian siswa dari sumber CSV mentah hingga Data Warehouse Star Schema di PostgreSQL dan analisis prediktif Machine Learning yang sepenuhnya terorkestrasi dengan Apache Airflow dalam Docker Compose.

## 1. Rumusan Masalah & Pertanyaan Analitik
1. Bagaimana distribusi nilai ujian (`exam_score`) dan tingkat kelulusan (`pass_status`) menurut tingkat kesulitan ujian (`exam_difficulty`)?
2. Faktor kebiasaan belajar dan gaya hidup apa yang paling berkorelasi dengan skor ujian?
3. Bagaimana perbedaan tingkat kelulusan menurut lingkungan belajar, konsistensi belajar, dan ketersediaan perangkat?
4. Seberapa akurat model Machine Learning memprediksi `exam_score` hanya dari fitur pra-ujian (bebas *data leakage*) dan fitur apa yang paling dominan?

## 2. Dataset
- **Sumber:** [Student Exam Performance and Success Dataset (Kaggle)](https://www.kaggle.com/datasets/mobeenfatimah/student-exam-performance-and-success-dataset)
- **Pemilik:** Mobeen Fatimah
- **Ukuran:** 100.000 baris × 44 kolom (1 baris = 1 siswa).
- **Sampel dalam Repo:** `data/sample/student_exam_performance_sample.csv` (100 baris) dan `data/sample/corrupted_batch.csv` (untuk uji skenario gagal). Dataset penuh tidak diunggah ke Git (diatur di `.gitignore`).
- Detail skema, lisensi, dan keterbatasan tersedia di [docs/data_dictionary.md](docs/data_dictionary.md).

## 3. Arsitektur & Teknologi
Lihat diagram arsitektur, Star Schema ERD, dan alur CI/CD lengkap di [docs/architecture.md](docs/architecture.md).
- **Orkestrasi:** Apache Airflow 2.10.4 (`LocalExecutor`, jadwal `@daily` + manual trigger)
- **Raw & Staging Storage:** Apache Parquet (`pyarrow`) + SHA-256 watermarking (idempotent)
- **Analytical Data Warehouse:** PostgreSQL 16 (Star Schema pada schema `dw`: 4 dimensi + 1 tabel fakta + view `dw.vw_student_analytics`)
- **Analisis & ML:** Python 3.11, pandas, scikit-learn, matplotlib, seaborn
- **Testing & CI/CD:** `pytest` (unit, data quality, DAG integrity), `ruff`, GitHub Actions, Docker Compose

## 4. Cara Instalasi & Menjalankan (Docker Compose)

### Prasyarat
- Docker Desktop (dengan `docker compose`)
- Dataset penuh diletakkan di `data/source/student_exam_performance.csv` (atau gunakan sampel di `data/sample/`).

### Langkah Menjalankan
```powershell
# 1. Salin konfigurasi environment (tanpa secret asli di Git)
Copy-Item .env.example .env

# 2. Build image dan jalankan seluruh service (Airflow + PostgreSQL Metadata + PostgreSQL DW)
docker compose up -d --build

# 3. Cek seluruh container sehat
docker compose ps -a
```

### Menjalankan Pipeline (Manual & Terjadwal)
- **Akses Airflow Web UI:** `http://localhost:8080` (default login: `airflow` / `airflow`).
- **Terjadwal otomatis:** Aktifkan toggle (*Unpause*) DAG `student_exam_performance_pipeline` — DAG berjalan otomatis setiap hari (`@daily`, `catchup=False`).
- **Manual:** Klik tombol **Play (Trigger DAG)** → biarkan parameter default (`data/source/student_exam_performance.csv`) → klik **Trigger**.

## 5. Demonstrasi Skenario Gagal, Alerting & Pemulihan
1. Di Airflow Web UI, klik **Play (Trigger DAG)** pada `student_exam_performance_pipeline`.
2. Ubah parameter `source_path` menjadi `data/sample/corrupted_batch.csv` dan centang `force_ingest`, lalu klik **Trigger**.
3. Task `validate_and_quarantine` akan gagal karena rasio baris invalid (10%) melebihi kontrak data (`max_invalid_ratio = 5%`). Baris rusak masuk ke `data/quarantine/`, Data Warehouse tetap terlindungi, dan `on_failure_callback` mencatat alert ke `reports/pipeline_alerts.jsonl` (serta webhook jika `ALERT_WEBHOOK_URL` diisi).
4. **Pemulihan:** Trigger ulang DAG dengan parameter default (`data/source/student_exam_performance.csv`) hingga seluruh 7 task kembali berstatus `success`.

## 6. Pengujian Otomatis & CI/CD
```powershell
# Jalankan linter
docker compose exec airflow-webserver ruff check src dags tests

# Jalankan seluruh test (Unit + Data Quality + DAG Integrity)
docker compose exec airflow-webserver pytest -v
```
Setiap `push` atau `pull_request` ke branch `main` otomatis memicu `.github/workflows/ci.yml` di GitHub Actions untuk menjalankan linting, validasi `docker-compose.yml`, dan seluruh suite `pytest`.

## 7. Ringkasan Hasil Analitik
- **Cleaning Impact:** 41.940 baris (41,94%) berhasil diselamatkan dibanding `dropna()`, termasuk pemulihan 2.965 nilai `"None"` pada `device_availability`.
- **Model Terbaik:** `HistGradientBoostingRegressor` (**MAE = 7.44**, **RMSE = 9.31**, **$R^2$ = 0.6602**), mengungguli baseline `Ridge Regression` ($R^2$ = 0.6420).
- **Fitur Paling Berpengaruh:** `previous_exam_score`, `exam_difficulty`, `study_hours_per_day`, dan `exam_preparation_days`.
- Laporan lengkap: [reports/final_report.md](reports/final_report.md).