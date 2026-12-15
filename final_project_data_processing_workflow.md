# FINAL PROJECT

## Praktikum Data Processing Workflow

### Proyek Pipeline Data End-to-End untuk Analisis Sains Data pada Beragam Domain

------------------------------------------------------------------------

## 1. Latar Belakang

Organisasi menghasilkan data dari berbagai sumber, format, dan
kecepatan. Data tersebut perlu dikumpulkan, divalidasi, dibersihkan,
ditransformasikan, disimpan, dan diproses secara terjadwal atau
real-time sebelum dapat digunakan untuk analisis dan pengambilan
keputusan.

Dalam proyek ini, mahasiswa berperan sebagai **Data Engineer sekaligus
Data Scientist** yang membangun pipeline pemrosesan data dari hulu ke
hilir. Pipeline harus mampu menangani data batch dan/atau streaming,
menjaga kualitas dan integritas data, mengelola kegagalan, serta
menyediakan data yang siap dianalisis.

Mahasiswa memilih topik Sains Data sesuai minatnya dan menggunakan dataset yang telah tersedia dari Kaggle atau sumber data publik lainnya. Proyek dapat berfokus pada analisis deskriptif, prediksi, klasifikasi, segmentasi, deteksi anomali, analisis teks, atau masalah analitik lain yang sesuai dengan karakteristik dataset. Fokus penilaian bukan hanya pada model atau hasil analisis, tetapi juga pada keandalan, kualitas, dan keterlacakan workflow data yang mendukungnya.

## 2. Tujuan Pembelajaran

Setelah menyelesaikan proyek, mahasiswa diharapkan mampu:

1.  Mengevaluasi pilihan arsitektur pemrosesan data dan merancang
    pipeline yang sesuai dengan karakteristik masalah.
2.  Mengimplementasikan ingestion data yang modular, andal, dan dapat
    dijalankan ulang tanpa menghasilkan duplikasi.
3.  Menerapkan validasi, pembersihan, transformasi, serta optimasi
    pemrosesan data.
4.  Mengorkestrasi workflow dengan DAG .
5.  Menguji kualitas data.
6.  Memantau kesehatan pipeline.
7.  Menerapkan CI/CD dan deployment berbasis Git.
8.  Menghasilkan insight atau analisis prediktif yang dapat
    dipertanggungjawabkan berdasarkan data hasil pipeline.

## 3. Deskripsi Tugas

Bangun sebuah **Data Processing Workflow end-to-end** untuk mengolah dataset publik dari sumber mentah menjadi dataset analitik yang dapat digunakan untuk menjawab pertanyaan bisnis atau penelitian pada topik Sains Data pilihan kelompok.

Memilih satu topik Sains Data, merumuskan masalah analitik yang jelas, dan menggunakan **dataset utama yang sudah tersedia dari Kaggle atau sumber data publik lainnya**. Dataset tidak boleh dibuat sendiri sebagai pengganti dataset utama proyek.

Contoh domain dan topik yang dapat dipilih (daftar ini tidak membatasi pilihan kelompok):

- **Retail/e-commerce:** analisis perilaku pelanggan, prediksi penjualan, rekomendasi produk, atau deteksi transaksi anomali.
- **Transportasi:** analisis pola perjalanan, prediksi permintaan perjalanan, atau estimasi waktu tempuh.
- **Energi:** analisis konsumsi listrik, prediksi beban, atau deteksi penggunaan tidak wajar.
- **Keuangan:** analisis risiko, klasifikasi kredit pada data yang diizinkan, atau deteksi anomali transaksi.
- **Kesehatan publik:** analisis tren penyakit atau kebutuhan layanan menggunakan data publik yang sah dan tidak mengidentifikasi individu.
- **Lingkungan dan iklim:** analisis kualitas udara, curah hujan, suhu, atau perubahan indikator lingkungan.
- **Pendidikan:** analisis capaian belajar, faktor yang berkaitan dengan performa, atau prediksi risiko akademik menggunakan data yang sah.
- **Olahraga:** analisis performa atlet/tim atau pola pertandingan.
- **Media dan teks:** analisis sentimen, klasifikasi teks, atau tren topik dari dataset publik yang sesuai lisensinya.
- **Domain lain:** topik dapat berasal dari bidang sosial, ekonomi, industri, sains, atau layanan publik selama masalah dan dataset mendukung capaian pembelajaran mata kuliah.

Sumber data yang diperbolehkan antara lain Kaggle, UCI Machine Learning Repository, data.go.id, Badan Pusat Statistik, World Bank Open Data, portal open data pemerintah, repositori ilmiah, atau API publik. Wajib mencantumkan tautan sumber, pemilik/penerbit data, lisensi atau ketentuan penggunaan, tanggal akses/unduh, versi atau periode data, unit observasi, dan keterbatasan dataset. Dataset utama harus merupakan data yang telah tersedia dari sumber tersebut. 

## 4. Persyaratan Teknis

### A. Perancangan arsitektur

-   Gambarkan arsitektur sistem dan aliran data dari sumber hingga hasil
    analitik.

### B. Data ingestion

-   Buat modul ingestion.
-   Jika menggunakan API, tangani pagination, rate limit, timeout,
    retry/backoff, dan kegagalan jaringan.
-   Terapkan incremental loading atau watermarking jika sumber
    mendukungnya.
-   Simpan data mentah dengan format yang sesuai, misalnya Parquet.

### C. Data quality dan transformasi

-   Definisikan kontrak data: skema, tipe data, kolom wajib, rentang
    nilai, dan aturan kualitas.
-   Validasi data sebelum masuk ke penyimpanan analitik; data yang tidak
    valid harus ditolak atau dikarantina dengan alasan yang tercatat.
-   Lakukan cleaning dan transformasi yang relevan: penanganan missing
    value, duplikasi, tipe data, outlier, join, agregasi, dan
    standardisasi.
-   Buat pengujian otomatis untuk aturan kualitas data.
-   Jelaskan dampak keputusan cleaning terhadap hasil analisis.

### D. Penyimpanan dan pemodelan data

-   Bangun analytical storage menggunakan DuckDB, PostgreSQL, atau
    teknologi setara.
-   Buat model dimensional, minimal Star Schema; Snowflake Schema atau
    incremental model dapat ditambahkan jika relevan.

### E. Orkestrasi workflow

-   Orkestrasi pipeline menggunakan Apache Airflow atau orchestrator
    setara.
-   DAG harus memiliki task yang terpisah dan memiliki dependensi yang
    jelas.
-   Pastikan task aman dijalankan ulang (idempotent).
-   Sertakan cara menjalankan pipeline secara manual dan terjadwal.

### F. Testing, lineage, monitoring, dan alerting

-   Buat unit test untuk fungsi penting dan pengujian DAG.
-   Buat mekanisme notifikasi kegagalan melalui log, webhook, atau kanal
    yang tersedia.
-   Demonstrasikan satu skenario kegagalan dan cara sistem mendeteksi
    serta pulih darinya.

### H. CI/CD dan deployment

-   Simpan kode di repository Git.
-   Buat pipeline CI untuk linting dan unit test, misalnya menggunakan
    GitHub Actions atau GitLab CI.
-   Siapkan deployment yang dapat direproduksi, misalnya dengan Docker
    Compose.
-   Jelaskan alur perubahan kode dari commit/push sampai pengujian dan
    deployment.
-   Sertakan konfigurasi yang diperlukan tanpa menyertakan secret,
    token, atau kredensial asli.

### I. Analisis Sains Data

-   Rumuskan pertanyaan analitik yang dapat dijawab oleh data.
-   Sajikan analisis eksploratif dan visualisasi yang relevan.
-   Bangun satu keluaran analitik utama, misal : model prediksi, deteksi
    anomali, segmentasi, atau analisis statistik yang sesuai dengan
    masalah.
-   Pastikan hasil analitik dapat ditelusuri ke dataset hasil pipeline.

## 5. Luaran yang Dikumpulkan

Setiap kelompok mengumpulkan:

1.  **Repository Git** berisi kode sumber, konfigurasi, pipeline CI, dan
    instruksi menjalankan proyek.
2.  **README** yang menjelaskan masalah, dataset, arsitektur, teknologi,
    cara instalasi, cara menjalankan, dan hasil.
3.  **Diagram arsitektur** serta data flow.
4.  **DAG workflow** dan bukti eksekusinya.
5.  **Dataset atau sampel data** yang dapat dibagikan, beserta
    dokumentasi sumber dan skema. Jangan unggah data berlisensi terbatas
    atau data sensitif.
6.  **Kode ingestion, validasi, transformasi, pemodelan, dan analisis**.
7.  **Unit test dan data quality test** beserta hasil pengujian.
8.  **Bukti monitoring/alerting** dan demonstrasi penanganan kegagalan.
9.  **Bukti CI/CD dan deployment**.
10. **Laporan akhir** yang memuat hasil analitik, evaluasi performa,
    keterbatasan, serta rekomendasi.
11. **Presentasi dan demo langsung** pipeline end-to-end.

## 6. Struktur Repository yang Disarankan

``` text
final-project/
├── README.md
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── .github/
│   └── workflows/
│       └── ci.yml
├── dags/
│   └── data_pipeline_dag.py
├── src/
│   ├── ingestion/
│   ├── validation/
│   ├── transformation/
│   ├── modeling/
│   └── analytics/
├── tests/
│   ├── unit/
│   ├── data_quality/
│   └── dags/
├── data/
│   └── sample/
├── sql/
├── docs/
│   ├── architecture.md
│   └── data_dictionary.md
├── reports/
│   └── final_report.md
└── notebooks/
```

Struktur tersebut adalah rekomendasi. Disesuikan sendiri.

## 7. Sesi Demo dan Code Review

Demo berupa video dengan camera on memperlihat wajah, mendemonstrasikan:

1.  Menjalankan pipeline dari awal atau menjalankan ulang pipeline yang
    sudah tersedia.
2.  Menunjukkan data mentah, hasil validasi, data hasil transformasi,
    dan tabel analitik.
3.  Menunjukkan hasil analisis serta menjelaskan insight dan
    keterbatasannya.
4.  Memicu satu kondisi gagal yang aman, memperlihatkan log/alert, lalu
    menjelaskan atau mendemonstrasikan pemulihan.
5.  Menunjukkan hasil test dan status CI/CD.

