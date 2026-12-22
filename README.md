# Rancang Bangun ETL Pipeline Terdistribusi Berbasis PySpark dan Benchmarking Performa In-Memory Processing pada Data E-Commerce Berskala Besar

Proyek Akhir Mata Kuliah **Big Data** · Institut Teknologi Bacharuddin Jusuf Habibie

| Nama | Kelas | NIM | Peran |
|---|---|---|---|
| A.Rafa Muhammad Islah | IK24C | 241011016 | Lead Data Engineer |
| *(tambahkan anggota lain)* | | | |

---

## Ringkasan

Proyek ini membangun pipeline data **bronze → silver → gold** dengan **PySpark** untuk mengolah ±110 juta event perilaku pengguna sebuah toko online (±13,7 GiB CSV mentah), lalu mengukur performanya secara sistematis: format data, engine, in-memory caching, jumlah partisi, ukuran data, partition pruning, dan paralelisme.

Seluruh transformasi memakai **PySpark DataFrame API**. Tidak ada konversi ke Pandas di dalam pipeline; Pandas hanya dipakai sebagai **pembanding** di eksperimen E2.

## Dataset

| Item | Keterangan |
|---|---|
| Nama | [eCommerce Behavior Data from Multi Category Store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (Kaggle) |
| File | `2019-Oct.csv` (5,28 GiB) dan `2019-Nov.csv` (8,39 GiB) |
| Jumlah baris | 109.950.743 (Oktober 42.448.764, November 67.501.979) |
| Periode | 1 Oktober – 30 November 2019 (UTC) |
| Kolom | `event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session` |

Dataset **tidak** disimpan di repositori ini (ukuran dan lisensi). Notebook mengunduhnya langsung dari Kaggle ke Google Colab.

## Arsitektur

```text
                    Google Colab (PySpark 3.5.5, local[*], 2 core, RAM ±12,7 GB)
┌─────────────────────────────────────────────────────────────────────────────────────┐
│  Kaggle API ──► BRONZE  CSV mentah (13,7 GiB, 110 jt baris)                          │
│                   │  01: EDA (schema, missing value, duplikat)                       │
│                   │  02: parse timestamp · buang baris tidak valid · deduplikasi     │
│                   ▼      isi "unknown" · kolom turunan · 1 shuffle                   │
│                 SILVER  Parquet snappy, partitionBy(event_date) → 61 folder          │
│                   │  03: working set 6 kolom → persist(MEMORY_ONLY) di RAM           │
│                   ▼                                                                  │
│                 GOLD    hourly_funnel · brand_revenue · category_conversion ·        │
│                         session_summary                                              │
│                   │  04–05: benchmark E1–E8                                          │
│                   ▼                                                                  │
│                 Hasil   grafik · results.csv · RINGKASAN_BENCHMARK.md                │
└─────────────────────────────────────────────────────────────────────────────────────┘
                  │ salinan permanen
                  ▼
            Google Drive  (MyDrive/bigdata-ecommerce/: lake/ dan results/)
```

## Struktur repositori

```text
BIG-DATA/
├── notebooks/
│   ├── 01_ingestion_eda.ipynb      Pekan 10  · ingestion, schema, missing value, duplikat
│   ├── 02_etl_silver.ipynb         Pekan 11  · ETL CSV → Parquet bersih
│   ├── 03_gold_analytics.ipynb     Pekan 11–12 · in-memory analytics, 4 tabel gold
│   ├── 04_benchmark.ipynb          Pekan 12  · benchmark E1–E7
│   └── 05_cache_benefit.ipynb      Pekan 12  · E8: kapan cache menguntungkan
├── src/
│   └── pipeline.py                 modul bersama: ETL, query, metrik Spark, alat benchmark
├── results/
│   ├── eda/                        ringkasan dan grafik EDA
│   ├── etl/                        ringkasan ETL
│   ├── gold/                       grafik insight + CSV tabel gold
│   └── benchmark/                  results.csv, grafik E1–E7, RINGKASAN_BENCHMARK.md
├── docs/
│   └── LOGBOOK.md                  logbook progres mingguan
└── README.md
```

## Cara menjalankan

Semua notebook dijalankan di **Google Colab** dengan **Runtime → Run all**.

1. Siapkan token Kaggle (`kaggle.json`): Kaggle → Settings → API → *Create Legacy API Key*.
2. Jalankan notebook **berurutan**: 01 → 02 → 03 → 04 → 05. Saat diminta, upload `kaggle.json` dan izinkan akses Google Drive.
3. Notebook 02 menyimpan silver ke Google Drive, sehingga notebook 03 dan 04 cukup menyalinnya tanpa ETL ulang. Jika ruang Drive tidak cukup, notebook 03/04 menjalankan ETL sendiri secara otomatis.

| Notebook | Perkiraan waktu (Colab gratis) |
|---|---|
| 01 · EDA | ±25 menit |
| 02 · ETL silver | ±30–45 menit |
| 03 · Gold analytics | ±20–30 menit |
| 04 · Benchmark | ±2–3 jam (bisa dilanjutkan jika sesi terputus) |
| 05 · E8 cache | ±45 menit |

Notebook 02–05 mengambil `src/pipeline.py` langsung dari repositori ini, jadi file tersebut harus ada di branch `main`.

## Optimasi yang diterapkan

| Optimasi | Di mana | Efek |
|---|---|---|
| Schema manual (tanpa `inferSchema`) | semua notebook | Tidak ada pembacaan tambahan 13,7 GiB untuk menebak tipe |
| Banyak metrik dalam satu agregasi | 01 | Profil semua kolom dengan satu kali baca data |
| `repartition(event_date)` sebelum `dropDuplicates` | 02 | Deduplikasi dan penataan file per tanggal dengan **satu** shuffle, bukan dua |
| Satu partisi Spark per tanggal saat menulis | 02 | 61 file untuk 61 tanggal, tanpa ledakan file kecil |
| Parquet kolumnar + snappy | 02 | File lebih kecil; query hanya membaca kolom yang dipakai (*column pruning*) |
| `partitionBy("event_date")` | 02, 04 | Filter tanggal hanya membuka folder yang relevan (*partition pruning*) |
| Working set 6 kolom di-`persist(MEMORY_ONLY)` | 03, 04 | Query berulang dibaca dari RAM, bukan disk |
| Cache tabel agregasi kecil | 01 | Satu kali baca CSV untuk tiga analisis turunan |
| `write.format("noop")` / `collect()` atas hasil kecil | 04 | Benchmark memaksa seluruh data diproses |

## Hasil EDA (notebook 01)

| Temuan | Jumlah | Tindakan di ETL |
|---|---|---|
| `category_code` kosong | 35.413.780 (32,21%) | Isi `"unknown"` |
| `brand` kosong | 15.331.243 (13,94%) | Isi `"unknown"` |
| `user_session` kosong | 12 | Buang baris |
| Harga = 0 | 256.761 (0,23%) | Buang baris |
| Baris duplikat | 130.739 (0,12%) | `dropDuplicates` |

- Distribusi event: view 94,89%, cart 3,60%, purchase 1,51% (rasio purchase/view 1,59%).
- Lonjakan aktivitas 15–17 November 2019 (view ±6 juta/hari, sekitar 3× hari biasa), dengan anomali purchase yang hampir 0 pada ±15 November lalu melonjak sehari kemudian.
- Sekitar 5,9 juta user, 208 ribu produk, 22,3 juta sesi, dan 4.452 brand (perkiraan HyperLogLog).
- Baseline baca CSV: ±26,6 MiB/s (±209 ribu baris/detik) dengan 2 core.

## Benchmark (notebook 04)

| # | Eksperimen | Variasi |
|---|---|---|
| E1 | Format data | CSV vs Parquet |
| E2 | Engine | Pandas (batas RAM 4 GiB) vs PySpark: 1 jt, 10 jt, 42,4 jt, 110 jt baris |
| E3 | Storage level | tanpa cache, MEMORY_ONLY, MEMORY_AND_DISK, DISK_ONLY |
| E4 | Shuffle partition | 2, 8, 16, 64, 200 (AQE nonaktif) |
| E5 | Ukuran data | 7 hari, Oktober, Oktober + November |
| E6 | Optimasi partisi | `partitionBy(event_date)` vs Parquet tanpa partisi |
| E7 | Paralelisme | `local[1]` vs `local[2]` |
| E8 | Manfaat cache saat sumber mahal | CSV Oktober + transformasi: tanpa cache vs MEMORY_ONLY (notebook 05) |

Metodologi: satu variabel diubah per eksperimen, setiap variasi diulang 3 kali dan dilaporkan median, E2 dan E7 dijalankan di proses terpisah (JVM baru per run), dan hasil disimpan setelah setiap run.

Hasil lengkap: [`results/benchmark/RINGKASAN_BENCHMARK.md`](results/benchmark/RINGKASAN_BENCHMARK.md).

## Kepatuhan terhadap aturan proyek

- Dataset > 5000 MB berformat CSV mentah: **13,7 GiB** ✓
- Tidak ada konversi PySpark DataFrame ke Pandas di tahap prapemrosesan ✓
- Filter, join, groupBy, dan agregasi memakai PySpark DataFrame API ✓
- Yang dibawa ke Python hanya hasil agregasi kecil untuk dicetak dan digambar ✓

## Batasan

- Spark berjalan dalam **mode lokal** di satu VM Colab (2 core logis). Konsep terdistribusi (partisi, shuffle, task paralel) tetap berlaku, tetapi tidak ada komunikasi antar-node sungguhan.
- Colab gratis tidak menjamin spesifikasi yang sama di setiap sesi, sehingga angka absolut bisa sedikit berbeda antar sesi. Karena itu setiap eksperimen diulang dan dilaporkan median.
- Pembanding Pandas memakai cara umum (`read_csv` seluruh file). Pandas dengan `chunksize` atau `usecols` bisa memakai memori lebih sedikit.
- Databricks Community Edition yang disebut di modul sudah ditutup sejak 1 Januari 2026; penggantinya (Free Edition) hanya menyediakan serverless compute tanpa pengaturan memori dan core, sehingga proyek memakai Google Colab.
