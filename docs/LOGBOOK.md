# Logbook Proyek Akhir Big Data

**Judul:** Rancang Bangun ETL Pipeline Terdistribusi Berbasis PySpark dan Benchmarking Performa In-Memory Processing pada Data E-Commerce Berskala Besar

---

## Pekan 9 · Pembentukan kelompok dan topik

| | |
|---|---|
| **Kegiatan** | Menentukan tema (ETL batch + benchmark, Kategori A pada modul) dan mencari dataset > 5000 MB |
| **Hasil** | Dataset *eCommerce Behavior Data from Multi Category Store* (Kaggle): 2 file CSV, total 13,7 GiB |
| **Kendala** | Rencana awal memakai Kubernetes lokal; diputuskan mengikuti modul (Google Colab + PySpark) |
| **Rencana berikutnya** | Menyiapkan environment Colab dan skrip ingestion |

## Pekan 10 · Ingestion dan EDA awal

| | |
|---|---|
| **Kegiatan** | Menyiapkan Google Colab, token Kaggle, Google Drive; menulis notebook `01_ingestion_eda` |
| **Hasil** | 109.950.743 baris terbaca tanpa memory crash. Missing value: `category_code` 32,21%, `brand` 13,94%, `user_session` 12 baris. Harga 0: 256.761 baris. Duplikat: 130.739 baris. Distribusi event: view 94,89%, cart 3,60%, purchase 1,51% |
| **Waktu eksekusi** | Profil kolom 527 s, agregasi harian 334 s, deduplikasi 570 s (CSV, 2 core) |
| **Kendala** | Databricks Community Edition sudah ditutup → memakai Colab. Fitur Secrets Colab gagal membaca token → diganti upload `kaggle.json`. Disk Colab terhapus saat sesi berakhir → setup dibuat otomatis di sel pertama |
| **Commit** | `01_ingestion_eda.ipynb`, `eda_summary.json`, grafik missing value dan event harian |

## Pekan 11 · ETL pipeline (silver)

| | |
|---|---|
| **Kegiatan** | Menulis modul `src/pipeline.py` dan notebook `02_etl_silver`: parse timestamp, buang baris tidak valid, deduplikasi, isi `"unknown"`, kolom turunan, tulis Parquet `partitionBy(event_date)` |
| **Optimasi** | `repartition(event_date)` sebelum `dropDuplicates` → hanya satu shuffle (terlihat di `explain()`); satu file per tanggal (61 file) |
| **Hasil** | Silver 109.563.335 baris (dibuang 387.408 baris, 0,35%). CSV 13,67 GiB → Parquet 3,94 GiB (3,5× lebih kecil). Waktu ETL 1.736 s (±29 menit). Semua validasi lolos |
| **Kendala** | Notebook terpisah di Colab memakai VM berbeda, sehingga data tidak bisa dibagi lewat disk → silver disalin ke Google Drive (64 s) dan dipulihkan otomatis oleh notebook berikutnya |
| **Rencana berikutnya** | Analitik gold dengan in-memory caching |

## Pekan 12 · Gold analytics dan benchmarking (Logbook Progress #1)

| | |
|---|---|
| **Kegiatan** | Notebook `03_gold_analytics` (4 tabel gold dari working set di RAM), `04_benchmark` (E1–E7), dan `05_cache_benefit` (E8) |
| **Hasil in-memory** | Fraction cached 100%, 0,84 GiB untuk 109,6 juta baris. Total revenue 505.126.293,44 konsisten di semua tabel gold |
| **Hasil benchmark** | E1 Parquet 10,5× lebih cepat dari CSV · E2 Pandas OOM di 42,4 juta baris, Spark selesai 110 juta baris dengan RAM ±1,2 GiB · E3 cache dari Parquet tidak mempercepat (65,3 s vs 74,9 s) · E4 16 partisi tercepat (62,9 s) · E5 throughput stabil ±1,87 juta baris/s · E6 pruning 1,3× · E7 speedup 0,97× · E8 cache dari CSV 17,7× lebih cepat per query, break-even ±2,4 query |
| **Kendala** | Query dari cache Parquet ternyata tidak lebih cepat → ditambah eksperimen E8 untuk menguji cache pada sumber yang mahal (CSV). Ulangan berulang pada DataFrame yang sama memakai ulang hasil shuffle → query dibuat ulang di setiap ulangan |
| **Rencana berikutnya** | README, draft laporan, visualisasi akhir |

## Pekan 13 · Visualisasi dan finalisasi kode (Logbook Progress #2)

| | |
|---|---|
| **Kegiatan** | Melengkapi README dengan hasil akhir dan daftar anggota, menyusun draft laporan |
| **Hasil** | README lengkap dengan hasil EDA, ETL, insight bisnis, dan benchmark E1–E8; semua grafik (9 grafik benchmark, 4 grafik insight) tersimpan sebagai output di notebook 03–05 |
| **Kendala** | Colab gratis praktis hanya punya satu core fisik, sehingga efek paralelisme tidak dapat ditunjukkan (dicatat sebagai batasan) |
| **Rencana berikutnya** | Video demo 5 menit dan persiapan Q&A |

## Pekan 14–15 · Presentasi akhir

| | |
|---|---|
| **Kegiatan** | Rekaman video YouTube (5 menit) dan latihan sesi tanya jawab |
| **Tautan video** | *(isi setelah video diunggah)* |
