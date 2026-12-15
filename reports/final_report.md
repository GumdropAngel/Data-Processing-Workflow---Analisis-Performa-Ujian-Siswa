# Laporan Akhir Proyek: End-to-End Data Processing Workflow — Analisis Performa Ujian Siswa

## 1. Ringkasan Eksekutif
Proyek ini membangun pipeline pemrosesan data *end-to-end* berbasis **Apache Airflow**, **PostgreSQL (Star Schema)**, **Docker Compose**, dan **GitHub Actions CI/CD** untuk mengolah 100.000 observasi performa ujian siswa dari data mentah CSV hingga analitik prediktif yang dapat ditelusuri (*traceable*).

## 2. Dampak Keputusan Cleaning terhadap Analisis
- Dari 100.000 baris, seluruhnya lolos aturan keras kontrak data (`0` baris dikarantina pada batch bersih).
- Ditemukan **41.940 baris (41,94%)** memiliki minimal 1 nilai kosong pada 7 kolom. Apabila dilakukan penghapusan baris naif (`dropna()`), hampir **42% sampel akan hilang** dan berpotensi menimbulkan bias seleksi.
- Pada kolom `device_availability`, sebanyak **2.965 baris** berisi teks `"None"` (tidak memiliki perangkat) yang secara bawaan dibaca `NaN` oleh pandas; pipeline memulihkannya kembali ke `"None"`.
- Kolom numerik (`previous_gpa`, `attendance_percentage`, `time_management_score`) diimputasi dengan **median** agar tahan terhadap outlier, sedangkan kolom kategorikal (`parent_education`, `notes_quality`, `sleep_quality`) diisi `"Unknown"` untuk menjaga keutuhan distribusi kategori.

## 3. Hasil Eksplorasi Data (dari `dw.vw_student_analytics`)
Performa siswa menurun konsisten seiring meningkatnya tingkat kesulitan ujian:
- **Easy** (24.762 siswa): rata-rata skor **69,43**, tingkat kelulusan **90,25%**.
- **Medium** (50.242 siswa): rata-rata skor **62,01**, tingkat kelulusan **78,90%**.
- **Hard** (24.996 siswa): rata-rata skor **54,42**, tingkat kelulusan **61,61%**.

Visualisasi lengkap tersimpan di `reports/figures/` (`01_exam_score_distribution.png` s.d. `04_model_evaluation_and_importance.png`).

## 4. Evaluasi Model Prediktif (Bebas *Data Leakage*)
Model memprediksi `exam_score` hanya menggunakan **39 fitur pra-ujian** (seluruh kolom pasca-ujian seperti `questions_correct`, `performance_grade`, dan `pass_status` dikeluarkan untuk mencegah *data leakage*) dengan pembagian 80% train / 20% test:

| Model | MAE | RMSE | $R^2$ |
| :--- | ---: | ---: | ---: |
| Ridge Regression (Baseline) | 7.6049 | 9.5533 | 0.6420 |
| **HistGradientBoostingRegressor (Terbaik)** | **7.4399** | **9.3069** | **0.6602** |

**Top 4 Faktor Penentu (*Permutation Importance* — Penurunan $R^2$):**
1. `previous_exam_score` (`0.4607`) — riwayat performa ujian sebelumnya merupakan prediktor paling dominan.
2. `exam_difficulty` (`0.2190`) — tingkat kesulitan ujian sangat memengaruhi variasi skor akhir.
3. `study_hours_per_day` (`0.1440`) — durasi belajar harian siswa.
4. `exam_preparation_days` (`0.1275`) — lama persiapan menjelang ujian.

## 5. Keterbatasan & Rekomendasi
- **Keterbatasan:** Data tidak memuat dimensi waktu longitudinal (hanya 1 kali ujian per siswa) dan belum mencakup fitur kualitas pengajaran atau mata pelajaran spesifik.
- **Rekomendasi:**
  1. Institusi dapat memprioritaskan intervensi dini bagi siswa dengan `previous_exam_score` rendah sebelum menghadapi ujian kategori `Hard`.
  2. Mendorong konsistensi `study_hours_per_day` dan persiapan jauh hari (`exam_preparation_days`) terbukti berkontribusi besar terhadap prediksi skor ujian.
  3. Untuk skala produksi lebih besar, pipeline dapat dikembangkan dengan partisi tanggal pada tabel fakta dan integrasi webhook Discord/Slack untuk notifikasi real-time.