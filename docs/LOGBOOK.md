# Logbook Proyek Akhir Big Data

**Judul:** Rancang Bangun ETL Pipeline Terdistribusi Berbasis PySpark dan Benchmarking Performa In-Memory Processing pada Data E-Commerce Berskala Besar

Isian bertanda `…` dilengkapi dari output notebook setelah dijalankan.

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
| **Hasil** | Data 109.950.743 baris terbaca tanpa memory crash. Missing value: `category_code` 32,21%, `brand` 13,94%, `user_session` 12 baris. Harga 0: 256.761 baris. Duplikat: 130.739 baris. Distribusi event: view 94,89%, cart 3,60%, purchase 1,51% |
| **Waktu eksekusi** | Profil kolom 527 s, agregasi harian 334 s, deduplikasi 570 s (CSV, 2 core) |
| **Kendala** | Databricks Community Edition sudah ditutup → memakai Colab. Fitur Secrets Colab gagal membaca token → diganti upload `kaggle.json`. Disk Colab terhapus saat sesi berakhir → setup dibuat otomatis di sel pertama |
| **Commit** | `01_ingestion_eda.ipynb`, `eda_summary.json`, grafik missing value dan event harian |

## Pekan 11 · ETL pipeline (silver)

| | |
|---|---|
| **Kegiatan** | Menulis modul `src/pipeline.py` dan notebook `02_etl_silver`: parse timestamp, buang baris tidak valid, deduplikasi, isi `"unknown"`, kolom turunan, tulis Parquet `partitionBy(event_date)` |
| **Optimasi** | `repartition(event_date)` sebelum `dropDuplicates` → hanya satu shuffle (terlihat di `explain()`); satu file per tanggal (61 file) |
| **Hasil** | Silver … baris (dibuang … baris). CSV 13,7 GiB → Parquet … GiB (…× lebih kecil). Waktu ETL … s |
| **Kendala** | … |
| **Rencana berikutnya** | Analitik gold dengan in-memory caching |

## Pekan 12 · Gold analytics dan benchmarking (Logbook Progress #1)

| | |
|---|---|
| **Kegiatan** | Notebook `03_gold_analytics` (4 tabel gold dari working set di RAM) dan `04_benchmark` (E1–E7) |
| **Hasil in-memory** | Fraction cached …%, memori … GiB. Query brand dari Parquet … s vs dari cache … s (…×) |
| **Hasil benchmark** | E1 Parquet …× lebih cepat dari CSV · E2 Pandas OOM mulai … baris, Spark selesai … · E3 cache …× lebih cepat · E4 partisi optimal … · E5 throughput … · E6 pruning …× · E7 speedup … |
| **Kendala** | … |
| **Rencana berikutnya** | README, draft laporan, visualisasi akhir |

## Pekan 13 · Visualisasi dan finalisasi kode (Logbook Progress #2)

| | |
|---|---|
| **Kegiatan** | Merapikan repositori (`notebooks/`, `src/`, `results/`, `docs/`), melengkapi README, menyusun draft laporan |
| **Hasil** | README lengkap; grafik E1–E7 dan insight gold di `results/`; draft laporan … |
| **Kendala** | … |
| **Rencana berikutnya** | Video demo 5 menit dan persiapan Q&A |

## Pekan 14–15 · Presentasi akhir

| | |
|---|---|
| **Kegiatan** | Rekaman video YouTube (5 menit) dan latihan sesi tanya jawab |
| **Tautan video** | … |
