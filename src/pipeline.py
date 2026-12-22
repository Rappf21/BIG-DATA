"""
pipeline.py
===========
Modul bersama proyek akhir Big Data:

    "Rancang Bangun ETL Pipeline Terdistribusi Berbasis PySpark dan Benchmarking
     Performa In-Memory Processing pada Data E-Commerce Berskala Besar"

Dipakai oleh notebook 02_etl_silver, 03_gold_analytics, dan 04_benchmark agar
logika ETL dan query hanya ditulis sekali (satu sumber kebenaran).

Modul ini juga bisa dijalankan sebagai skrip. Benchmark memakainya untuk
menjalankan setiap job di PROSES TERPISAH (JVM baru setiap run):

    python pipeline.py build-silver      [--driver-memory 8g]
    python pipeline.py pandas-job        --input a.csv [b.csv ...]
    python pipeline.py spark-csv-job     --master local[*] --input a.csv [b.csv ...]
    python pipeline.py spark-parquet-job --master local[1]

Aturan proyek (modul dosen): seluruh transformasi data memakai PySpark
DataFrame API. Pandas HANYA dipakai di `pandas_job` sebagai pembanding
benchmark (eksperimen E2), bukan bagian dari pipeline.
"""

import argparse
import csv
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime

# ---------------------------------------------------------------------------
# 1. Lokasi dan konstanta
# ---------------------------------------------------------------------------

DATA_DIR = "/content/data"
CSV_FILES = {
    "2019-Oct": f"{DATA_DIR}/2019-Oct.csv",
    "2019-Nov": f"{DATA_DIR}/2019-Nov.csv",
}
KAGGLE_DATASET = "mkechinov/ecommerce-behavior-data-from-multi-category-store"
KAGGLE_TOKEN = os.path.expanduser("~/.kaggle/kaggle.json")

# Data lake lokal di disk Colab (cepat, tetapi terhapus saat sesi berakhir)
LAKE_LOCAL = "/content/lake"
SILVER_LOCAL = f"{LAKE_LOCAL}/silver/events"
GOLD_LOCAL = f"{LAKE_LOCAL}/gold"
BENCH_LOCAL = f"{LAKE_LOCAL}/bench"
LOG_DIR = "/content/logs"

# Salinan permanen di Google Drive
DRIVE_MOUNT = "/content/drive"
DRIVE_ROOT = f"{DRIVE_MOUNT}/MyDrive/bigdata-ecommerce"
SILVER_DRIVE = f"{DRIVE_ROOT}/lake/silver/events"
GOLD_DRIVE = f"{DRIVE_ROOT}/lake/gold"
RESULTS_DRIVE = f"{DRIVE_ROOT}/results"

# Kolom mentah sesuai header CSV
RAW_COLS = ["event_time", "event_type", "product_id", "category_id",
            "category_code", "brand", "price", "user_id", "user_session"]

# Schema manual (tanpa inferSchema): tidak ada pembacaan tambahan 14 GiB
SCHEMA_DDL = ("event_time STRING, event_type STRING, product_id BIGINT, "
              "category_id BIGINT, category_code STRING, brand STRING, "
              "price DOUBLE, user_id BIGINT, user_session STRING")

# Kolom tabel silver
SILVER_COLS = ["event_ts", "event_date", "event_hour", "event_type",
               "product_id", "category_id", "category_code", "category_main",
               "brand", "price", "user_id", "user_session"]

# Working set in-memory: hanya kolom yang dibutuhkan query analitik
WORKSET_COLS = ["event_date", "event_hour", "event_type",
                "brand", "category_main", "price"]

# Angka hasil EDA (notebook 01) untuk validasi
EDA_ROWS_TOTAL = 109_950_743
EDA_ROWS_OCT = 42_448_764
EDA_ROWS_NOV = 67_501_979
EDA_DUPLICATES = 130_739
EDA_PRICE_ZERO = 256_761
EDA_SESSION_NULL = 12

TIMINGS = {}

# ---------------------------------------------------------------------------
# 2. Setup Google Colab: Drive, token Kaggle, dataset
# ---------------------------------------------------------------------------

def in_colab():
    try:
        import google.colab  # noqa: F401
        return True
    except ImportError:
        return False


def drive_ready():
    return os.path.isdir(f"{DRIVE_MOUNT}/MyDrive")


def mount_drive():
    """Hubungkan Google Drive (sekali per sesi). Mengembalikan True jika berhasil."""
    if drive_ready():
        return True
    if not in_colab():
        print("Bukan di Google Colab: Google Drive dilewati.")
        return False
    from google.colab import drive
    drive.mount(DRIVE_MOUNT)
    return drive_ready()


def ensure_kaggle_token():
    if os.path.exists(KAGGLE_TOKEN):
        return
    from google.colab import files
    print("Pilih file kaggle.json (token API Kaggle) ...")
    uploaded = files.upload()
    if not uploaded:
        raise RuntimeError("kaggle.json belum dipilih.")
    os.makedirs(os.path.dirname(KAGGLE_TOKEN), exist_ok=True)
    shutil.move(list(uploaded.keys())[0], KAGGLE_TOKEN)
    os.chmod(KAGGLE_TOKEN, 0o600)


def ensure_dataset():
    """Unduh dataset dari Kaggle jika CSV belum ada di disk Colab."""
    if not all(os.path.exists(p) for p in CSV_FILES.values()):
        ensure_kaggle_token()
        os.makedirs(DATA_DIR, exist_ok=True)
        print("Mengunduh dataset dari Kaggle (zip ±4,3 GB, diekstrak menjadi ±14 GB) ...")
        subprocess.run(["kaggle", "datasets", "download", "-d", KAGGLE_DATASET,
                        "-p", DATA_DIR, "--unzip"], check=True)
    for name, path in CSV_FILES.items():
        print(f"  {name}.csv: {os.path.getsize(path) / 1024**3:.2f} GiB")


# ---------------------------------------------------------------------------
# 3. SparkSession
# ---------------------------------------------------------------------------

def get_spark(app_name, master="local[*]", driver_memory="8g",
              shuffle_partitions=64, extra=None, verbose=True):
    """Membuat SparkSession mode lokal dengan konfigurasi baseline proyek.

    Catatan: spark.driver.memory hanya berlaku jika JVM belum berjalan.
    Jika sesi Spark sudah pernah dibuat di runtime ini, pilih
    Runtime -> Restart session terlebih dahulu.
    """
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder
               .master(master)
               .appName(app_name)
               .config("spark.driver.memory", driver_memory)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
               .config("spark.ui.showConsoleProgress", "false"))
    for key, value in (extra or {}).items():
        builder = builder.config(key, str(value))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if verbose:
        sc = spark.sparkContext
        print(f"Spark {spark.version} | master {sc.master} | core {sc.defaultParallelism} | "
              f"driver memory {sc.getConf().get('spark.driver.memory', '?')}")
    return spark


# ---------------------------------------------------------------------------
# 4. Ingestion dan ETL (bronze -> silver)
# ---------------------------------------------------------------------------

def read_raw(spark, paths=None):
    """BRONZE: membaca CSV mentah dengan schema manual."""
    paths = paths or list(CSV_FILES.values())
    return (spark.read
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .schema(SCHEMA_DDL)
            .csv(paths))


def clean_events(raw):
    """SILVER: membersihkan dan memperkaya data event (berdasarkan temuan EDA).

    1. event_time teks "2019-10-01 00:00:00 UTC" diubah menjadi timestamp.
    2. Baris tidak valid dibuang: timestamp gagal parse, user_session kosong
       (12 baris), harga <= 0 (256.761 baris).
    3. Kolom event_date dibuat sebagai kunci partisi.
    4. repartition("event_date") lalu dropDuplicates: duplikat (130.739 baris)
       selalu punya event_date yang sama, sehingga deduplikasi bisa memakai
       partisi yang sudah ada. Hasilnya hanya SATU shuffle, bukan dua
       (satu untuk deduplikasi + satu untuk menata file per tanggal).
    5. brand kosong -> "unknown"; category_code kosong -> "unknown";
       category_main = segmen pertama category_code (mis. "electronics").
    """
    from pyspark.sql import functions as F

    df = (raw
          .withColumn("event_ts", F.to_timestamp(
              F.regexp_replace("event_time", " UTC$", ""), "yyyy-MM-dd HH:mm:ss"))
          .where(F.col("event_ts").isNotNull()
                 & F.col("user_session").isNotNull()
                 & (F.col("price") > 0))
          .withColumn("event_date", F.to_date("event_ts")))

    df = (df
          .repartition("event_date")
          .dropDuplicates(RAW_COLS + ["event_date"]))

    df = (df
          .withColumn("event_hour", F.hour("event_ts"))
          .withColumn("brand", F.expr("coalesce(nullif(lower(trim(brand)), ''), 'unknown')"))
          .withColumn("category_code", F.expr("coalesce(nullif(trim(category_code), ''), 'unknown')"))
          .withColumn("category_main", F.element_at(F.split("category_code", r"\."), 1))
          .select(*SILVER_COLS))
    return df


def workset_from_raw(raw):
    """Working set (6 kolom) yang dihitung langsung dari CSV mentah, untuk E8.
    Setiap kali dipakai tanpa cache, Spark harus mem-parse ulang seluruh CSV
    dan mengulang transformasinya (lineage mahal)."""
    from pyspark.sql import functions as F
    ts = F.to_timestamp(F.regexp_replace("event_time", " UTC$", ""), "yyyy-MM-dd HH:mm:ss")
    category = F.expr("coalesce(nullif(trim(category_code), ''), 'unknown')")
    return (raw
            .withColumn("event_ts", ts)
            .where(F.col("event_ts").isNotNull()
                   & F.col("user_session").isNotNull()
                   & (F.col("price") > 0))
            .select(F.to_date("event_ts").alias("event_date"),
                    F.hour("event_ts").alias("event_hour"),
                    "event_type",
                    F.expr("coalesce(nullif(lower(trim(brand)), ''), 'unknown')").alias("brand"),
                    F.element_at(F.split(category, r"\."), 1).alias("category_main"),
                    "price"))


def write_silver(df, path=SILVER_LOCAL):
    """Menulis silver sebagai Parquet (snappy) yang dipartisi per event_date.
    Karena setiap tanggal ada di satu partisi Spark, setiap folder tanggal
    berisi satu file (tidak ada ledakan file kecil)."""
    (df.write
       .mode("overwrite")
       .option("compression", "snappy")
       .partitionBy("event_date")
       .parquet(path))


def build_silver(driver_memory="8g", path=SILVER_LOCAL):
    """Menjalankan ETL lengkap (dipakai oleh `ensure_silver` lewat subprocess)."""
    spark = get_spark("build_silver", driver_memory=driver_memory)
    t0 = time.perf_counter()
    write_silver(clean_events(read_raw(spark)), path)
    seconds = time.perf_counter() - t0
    rows = spark.read.parquet(path).count()
    spark.stop()
    return {"rows": rows, "seconds": round(seconds, 1)}


# ---------------------------------------------------------------------------
# 5. Utilitas file: ukuran folder, salin ke/dari Drive, pastikan silver ada
# ---------------------------------------------------------------------------

def dir_stats(path):
    """(jumlah file data, total byte) dalam folder, tanpa _SUCCESS dan .crc."""
    n_files, total = 0, 0
    for root, _, names in os.walk(path):
        for name in names:
            if name.startswith((".", "_")):
                continue
            n_files += 1
            total += os.path.getsize(os.path.join(root, name))
    return n_files, total


def partition_sizes(path):
    """{nama folder partisi: byte} untuk dataset yang dipartisi."""
    sizes = {}
    for entry in sorted(os.listdir(path)):
        full = os.path.join(path, entry)
        if os.path.isdir(full) and "=" in entry:
            sizes[entry] = dir_stats(full)[1]
    return sizes


def is_complete(path):
    return os.path.exists(os.path.join(path, "_SUCCESS"))


def copy_tree(src, dst, label="data"):
    """Menyalin folder (mis. ke Google Drive). Jika ruang tidak cukup atau
    penyalinan gagal, salinan setengah jadi dihapus dan fungsi mengembalikan False."""
    _, size = dir_stats(src)
    os.makedirs(os.path.dirname(dst.rstrip("/")), exist_ok=True)
    try:
        free = shutil.disk_usage(os.path.dirname(dst.rstrip("/"))).free
    except OSError:
        free = None
    if free is not None and free < size * 1.1:
        print(f"Ruang tidak cukup untuk {label}: butuh {size / 1024**3:.2f} GiB, "
              f"tersisa {free / 1024**3:.2f} GiB. Penyalinan dilewati.")
        return False
    print(f"Menyalin {label} ({size / 1024**3:.2f} GiB) ke {dst} ...")
    t0 = time.perf_counter()
    try:
        if os.path.exists(dst):
            shutil.rmtree(dst)
        shutil.copytree(src, dst)
    except OSError as err:
        print(f"Penyalinan gagal: {err}. Salinan setengah jadi dihapus.")
        shutil.rmtree(dst, ignore_errors=True)
        return False
    print(f"  selesai dalam {time.perf_counter() - t0:.0f} detik")
    return True


def ensure_silver(driver_memory="8g"):
    """Memastikan silver tersedia di disk Colab:
    1) sudah ada di disk  -> langsung dipakai
    2) ada di Drive       -> disalin ke disk (lebih cepat daripada ETL ulang)
    3) belum ada          -> unduh CSV lalu jalankan ETL di proses terpisah
    """
    if is_complete(SILVER_LOCAL):
        print("Silver sudah ada di disk Colab.")
        return SILVER_LOCAL
    if mount_drive() and is_complete(SILVER_DRIVE):
        print("Menyalin silver dari Google Drive ke disk Colab ...")
        t0 = time.perf_counter()
        shutil.rmtree(SILVER_LOCAL, ignore_errors=True)
        shutil.copytree(SILVER_DRIVE, SILVER_LOCAL)
        print(f"  selesai dalam {time.perf_counter() - t0:.0f} detik")
        return SILVER_LOCAL
    print("Silver belum ada di disk maupun Drive. Menjalankan ETL (±30-45 menit) ...")
    ensure_dataset()
    os.makedirs(LOG_DIR, exist_ok=True)
    log = f"{LOG_DIR}/build_silver.log"
    run = run_monitored([sys.executable, os.path.abspath(__file__), "build-silver",
                         "--driver-memory", driver_memory], log_path=log)
    if run["returncode"] != 0 or not is_complete(SILVER_LOCAL):
        raise RuntimeError(f"ETL gagal. Periksa log: {log}")
    print(f"  ETL selesai dalam {run['wall_s']:.0f} detik: {run['result']}")
    if drive_ready():
        copy_tree(SILVER_LOCAL, SILVER_DRIVE, "silver")
    return SILVER_LOCAL


# ---------------------------------------------------------------------------
# 6. Query analitik (tabel gold dan beban kerja benchmark)
# ---------------------------------------------------------------------------

def _event_counts(F):
    return [F.sum((F.col("event_type") == ev).cast("long")).alias(alias)
            for ev, alias in [("view", "views"), ("cart", "carts"), ("purchase", "purchases")]]


def q_hourly_funnel(df):
    """Gold 1: jumlah view, cart, purchase per tanggal dan jam."""
    from pyspark.sql import functions as F
    return (df.groupBy("event_date", "event_hour")
              .agg(*_event_counts(F))
              .orderBy("event_date", "event_hour"))


def q_brand_revenue(df):
    """Gold 2: revenue (total price event purchase) per brand."""
    from pyspark.sql import functions as F
    return (df.where(F.col("event_type") == "purchase")
              .groupBy("brand")
              .agg(F.round(F.sum("price"), 2).alias("revenue"),
                   F.count(F.lit(1)).alias("purchases"),
                   F.round(F.avg("price"), 2).alias("avg_price"))
              .orderBy(F.desc("revenue")))


def q_category_conversion(df):
    """Gold 3: konversi per kategori utama (purchase / view x 100)."""
    from pyspark.sql import functions as F
    return (df.groupBy("category_main")
              .agg(*_event_counts(F))
              .withColumn("cart_rate_pct", F.round(F.col("carts") / F.col("views") * 100, 3))
              .withColumn("conversion_pct", F.round(F.col("purchases") / F.col("views") * 100, 3))
              .orderBy(F.desc("views")))


def q_session_summary(df):
    """Gold 4: ringkasan per sesi (jumlah event, belanja, durasi)."""
    from pyspark.sql import functions as F
    is_purchase = F.col("event_type") == "purchase"
    return (df.groupBy("user_session")
              .agg(F.min("user_id").alias("user_id"),
                   F.count(F.lit(1)).alias("n_events"),
                   *_event_counts(F),
                   F.round(F.sum(F.when(is_purchase, F.col("price")).otherwise(0.0)), 2).alias("revenue"),
                   F.min("event_ts").alias("session_start"),
                   F.max("event_ts").alias("session_end"))
              .withColumn("duration_s",
                          F.col("session_end").cast("long") - F.col("session_start").cast("long")))


QUERY_SET = [("q1_funnel", q_hourly_funnel),
             ("q2_brand", q_brand_revenue),
             ("q3_category", q_category_conversion)]


def run_query_set(df):
    """Menjalankan Q1-Q3 berurutan. Setiap query diakhiri collect() atas hasil
    agregasi yang kecil, sehingga seluruh data benar-benar diproses (bukan
    sekadar show() yang hanya membaca sebagian)."""
    times = {}
    for name, query in QUERY_SET:
        t0 = time.perf_counter()
        query(df).collect()
        times[f"{name}_s"] = round(time.perf_counter() - t0, 3)
    times["total_s"] = round(sum(times.values()), 3)
    return times


def q_e2_spark(df):
    """Beban kerja E2 (identik dengan pandas_job): jumlah event per jenis dan
    10 brand dengan revenue tertinggi, dihitung dari SATU kali pembacaan data."""
    from pyspark.sql import functions as F
    agg = (df.groupBy("event_type", "brand")
             .agg(F.count(F.lit(1)).alias("n"), F.sum("price").alias("revenue"))
             .cache())
    agg.count()
    counts = agg.groupBy("event_type").agg(F.sum("n").alias("n")).collect()
    top = (agg.where(F.col("event_type") == "purchase")
              .orderBy(F.desc("revenue")).limit(10).collect())
    agg.unpersist()
    return counts, top


# ---------------------------------------------------------------------------
# 7. Metrik Spark lewat REST API (tab Storage dan Stages pada Spark UI)
# ---------------------------------------------------------------------------

def _rest(spark, endpoint):
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/{endpoint}"
    with urllib.request.urlopen(url, timeout=30) as resp:
        return json.loads(resp.read().decode())


def storage_info(spark):
    """Isi tab Storage Spark UI: fraction cached, memori, dan disk terpakai."""
    time.sleep(1)  # beri waktu listener Spark memperbarui status
    try:
        rdds = _rest(spark, "storage/rdd")
    except Exception as err:  # noqa: BLE001
        print("REST API Spark tidak tersedia:", err)
        return None
    total = sum(r.get("numPartitions", 0) for r in rdds)
    cached = sum(r.get("numCachedPartitions", 0) for r in rdds)
    return {
        "storage_level": rdds[0].get("storageLevel", "") if rdds else "",
        "partitions": total,
        "cached_partitions": cached,
        "fraction_cached": (cached / total) if total else 0.0,
        "memory_bytes": sum(r.get("memoryUsed", 0) for r in rdds),
        "disk_bytes": sum(r.get("diskUsed", 0) for r in rdds),
    }


def print_storage(info):
    if not info:
        print("Tidak ada data yang di-cache.")
        return
    print(f"Storage level   : {info['storage_level']}")
    print(f"Fraction cached : {info['fraction_cached'] * 100:.1f}% "
          f"({info['cached_partitions']}/{info['partitions']} partisi)")
    print(f"Memori terpakai : {info['memory_bytes'] / 1024**3:.2f} GiB")
    print(f"Disk terpakai   : {info['disk_bytes'] / 1024**3:.2f} GiB")


STAGE_KEYS = ["inputBytes", "inputRecords", "shuffleReadBytes", "shuffleWriteBytes",
              "memoryBytesSpilled", "diskBytesSpilled", "executorRunTime", "jvmGcTime"]


def last_stage_id(spark):
    try:
        return max((s.get("stageId", -1) for s in _rest(spark, "stages")), default=-1)
    except Exception:  # noqa: BLE001
        return -1


def stage_metrics_since(spark, after_stage_id):
    """Menjumlahkan metrik semua stage yang selesai setelah `after_stage_id`."""
    time.sleep(1)
    totals = {k: 0 for k in STAGE_KEYS}
    try:
        stages = _rest(spark, "stages")
    except Exception:  # noqa: BLE001
        return totals
    for stage in stages:
        if stage.get("stageId", -1) > after_stage_id and stage.get("status") == "COMPLETE":
            for key in STAGE_KEYS:
                totals[key] += stage.get(key, 0) or 0
    return totals


# ---------------------------------------------------------------------------
# 8. Alat benchmark: timer, penyimpan hasil, runner proses terpisah
# ---------------------------------------------------------------------------

class Timer:
    """with Timer("nama"): ...  -> mencetak dan menyimpan waktu (detik)."""

    def __init__(self, label=None, verbose=True):
        self.label, self.verbose, self.seconds = label, verbose, None

    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, *exc):
        self.seconds = round(time.perf_counter() - self.t0, 3)
        if self.label:
            TIMINGS[self.label] = self.seconds
            if self.verbose:
                print(f"Waktu {self.label}: {self.seconds:,.1f} detik")


RESULT_FIELDS = ["timestamp", "experiment", "series", "variant", "rep", "metric", "value"]


class ResultStore:
    """Menyimpan hasil benchmark ke CSV format panjang (satu metrik per baris).
    Ditulis langsung setelah setiap run, sehingga jika sesi Colab terputus,
    run yang sudah selesai tidak diulang (lihat `done`)."""

    def __init__(self, path):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if not os.path.exists(path):
            with open(path, "w", newline="") as f:
                csv.writer(f).writerow(RESULT_FIELDS)

    def rows(self):
        with open(self.path, newline="") as f:
            out = []
            for row in csv.DictReader(f):
                row["value"] = float(row["value"])
                out.append(row)
            return out

    def done(self, experiment, variant, rep, series=""):
        return any(r["experiment"] == experiment and r["variant"] == str(variant)
                   and r["rep"] == str(rep) and r["series"] == series
                   for r in self.rows())

    def add(self, experiment, variant, rep, metrics, series=""):
        stamp = datetime.now().isoformat(timespec="seconds")
        with open(self.path, "a", newline="") as f:
            writer = csv.writer(f)
            for metric, value in metrics.items():
                if value is None:
                    continue
                writer.writerow([stamp, experiment, series, variant, rep, metric, value])

    def summary(self):
        """{(experiment, series, variant, metric): {median, min, max, n}} berurutan."""
        grouped = {}
        for r in self.rows():
            key = (r["experiment"], r["series"], r["variant"], r["metric"])
            grouped.setdefault(key, []).append(r["value"])
        return {k: {"median": statistics.median(v), "min": min(v), "max": max(v), "n": len(v)}
                for k, v in grouped.items()}


def run_monitored(cmd, limit_bytes=None, log_path=None, poll_s=0.2):
    """Menjalankan perintah di proses terpisah sambil memantau RAM (RSS seluruh
    pohon proses). Jika `limit_bytes` terlampaui, proses dihentikan paksa
    (SIGKILL, kode keluar -9), meniru OOM-killer pada container ber-limit memori.
    Output stdout/stderr ditulis ke file agar pipe tidak penuh."""
    import psutil
    os.makedirs(LOG_DIR, exist_ok=True)
    log_path = log_path or f"{LOG_DIR}/run_{int(time.time())}.log"
    out_path = log_path + ".out"
    peak, killed = 0, False
    with open(out_path, "w") as out, open(log_path, "w") as err:
        t0 = time.perf_counter()
        proc = subprocess.Popen(cmd, stdout=out, stderr=err)
        root = psutil.Process(proc.pid)
        while proc.poll() is None:
            try:
                procs = [root] + root.children(recursive=True)
            except psutil.Error:
                procs = []
            rss = 0
            for p in procs:
                try:
                    rss += p.memory_info().rss
                except psutil.Error:
                    pass
            peak = max(peak, rss)
            if limit_bytes and rss > limit_bytes and not killed:
                for p in reversed(procs):
                    try:
                        p.kill()
                    except psutil.Error:
                        pass
                killed = True
            time.sleep(poll_s)
        proc.wait()
        wall = time.perf_counter() - t0
    result = None
    with open(out_path) as f:
        for line in f:
            if line.startswith("RESULT "):
                result = json.loads(line[len("RESULT "):])
    return {"returncode": proc.returncode, "killed": killed, "peak_bytes": peak,
            "wall_s": round(wall, 3), "result": result, "log": log_path}


def tail(path, n=15):
    """n baris terakhir sebuah log (untuk melihat penyebab job gagal)."""
    try:
        with open(path, errors="replace") as f:
            return "".join(f.readlines()[-n:])
    except OSError:
        return "(log tidak ditemukan)"


def make_sample(src, dst, n_rows):
    """Header + n_rows baris pertama (seperti `head`), dibaca baris per baris."""
    if os.path.exists(dst):
        return dst
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = dst + ".tmp"
    with open(src, "rb") as fin, open(tmp, "wb") as fout:
        for i, line in enumerate(fin):
            fout.write(line)
            if i >= n_rows:
                break
    os.replace(tmp, dst)
    return dst


# ---------------------------------------------------------------------------
# 9. Job yang dijalankan di proses terpisah (dipanggil lewat CLI)
# ---------------------------------------------------------------------------

def pandas_job(paths):
    """PEMBANDING E2: cara umum Pandas, memuat seluruh file ke RAM lalu
    menghitung query yang sama dengan q_e2_spark."""
    import pandas as pd
    t0 = time.perf_counter()
    parts = [pd.read_csv(p) for p in paths]
    df = parts[0] if len(parts) == 1 else pd.concat(parts, ignore_index=True)
    load_s = time.perf_counter() - t0
    df["event_type"].value_counts()
    df[df["event_type"] == "purchase"].groupby("brand")["price"].sum().nlargest(10)
    return {"rows": int(len(df)), "load_s": round(load_s, 3),
            "query_s": round(time.perf_counter() - t0, 3)}


def spark_csv_job(master, paths, driver_memory):
    spark = get_spark("e2_spark_csv", master=master, driver_memory=driver_memory, verbose=False)
    t0 = time.perf_counter()
    counts, _ = q_e2_spark(read_raw(spark, paths))
    query_s = time.perf_counter() - t0
    spark.stop()
    return {"rows": int(sum(r["n"] for r in counts)), "query_s": round(query_s, 3)}


def spark_parquet_job(master, driver_memory, silver=SILVER_LOCAL):
    spark = get_spark(f"e7_{master}", master=master, driver_memory=driver_memory, verbose=False)
    times = run_query_set(spark.read.parquet(silver))
    spark.stop()
    return times


# ---------------------------------------------------------------------------
# 10. Laporan hasil benchmark: tabel, grafik, ringkasan markdown
# ---------------------------------------------------------------------------

EXPERIMENTS = {
    "E1": {"judul": "E1 · Format data: CSV vs Parquet (data Oktober)",
           "metrics": ["query_s", "rows_per_s", "input_gib"],
           "chart": "query_s", "ylabel": "Waktu query (detik)"},
    "E2": {"judul": "E2 · Engine: Pandas vs PySpark (batas memori ±4 GiB)",
           "metrics": ["wall_s", "peak_ram_gib", "status_ok", "rows"],
           "chart": "wall_s", "ylabel": "Waktu total proses (detik, skala log)", "log": True},
    "E3": {"judul": "E3 · Storage level (in-memory caching), Q1-Q3 pada 110 juta baris",
           "metrics": ["load_s", "q1_funnel_s", "q2_brand_s", "q3_category_s", "total_s",
                       "total_incl_load_s", "fraction_cached", "memory_gib", "disk_gib"],
           "chart": "total_s", "ylabel": "Waktu Q1+Q2+Q3 (detik)"},
    "E4": {"judul": "E4 · Jumlah shuffle partition (AQE nonaktif, data Oktober)",
           "metrics": ["query_s", "shuffle_write_gib", "spill_disk_gib", "spill_mem_gib"],
           "chart": "query_s", "ylabel": "Waktu session summary (detik)"},
    "E5": {"judul": "E5 · Ukuran data (Parquet, Q1-Q3 tanpa cache)",
           "metrics": ["rows", "total_s", "rows_per_s"],
           "chart": "total_s", "ylabel": "Waktu Q1+Q2+Q3 (detik)"},
    "E6": {"judul": "E6 · Optimasi partisi: filter satu tanggal (17 Nov 2019)",
           "metrics": ["query_s", "input_gib", "input_rows"],
           "chart": "query_s", "ylabel": "Waktu query (detik)"},
    "E7": {"judul": "E7 · Paralelisme: local[1] vs local[2]",
           "metrics": ["total_s", "wall_s", "speedup", "efisiensi"],
           "chart": "total_s", "ylabel": "Waktu Q1+Q2+Q3 (detik)"},
    "E8": {"judul": "E8 · Cache saat sumber mahal: CSV Oktober + transformasi",
           "metrics": ["load_s", "q1_funnel_s", "q2_brand_s", "q3_category_s", "total_s",
                       "total_incl_load_s", "fraction_cached", "memory_gib"],
           "chart": "total_incl_load_s", "ylabel": "Waktu muat cache + Q1–Q3 (detik)"},
}

# Palet kategorikal tervalidasi (slot 1-3, aman untuk buta warna)
SERIES_COLORS = ["#257de0", "#f47230", "#00b894"]
TEXT_PRIMARY, TEXT_SECONDARY, GRID = "#191919", "#666666", "#e6e6e6"


def style_axes(ax, title=None, xlabel=None, ylabel=None, grid_axis="y"):
    """Gaya grafik seragam: grid tipis, tanpa bingkai atas/kanan, teks abu."""
    if title:
        ax.set_title(title, color=TEXT_PRIMARY, fontsize=11, loc="left")
    if xlabel:
        ax.set_xlabel(xlabel, color=TEXT_SECONDARY)
    if ylabel:
        ax.set_ylabel(ylabel, color=TEXT_SECONDARY)
    ax.grid(axis=grid_axis, color=GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#bbbbbb")
    ax.tick_params(colors=TEXT_SECONDARY)


def _ordered(seq):
    out = []
    for item in seq:
        if item not in out:
            out.append(item)
    return out


def _fmt(x):
    if x is None:
        return "-"
    ax = abs(x)
    if ax >= 1_000_000:
        return f"{x:,.0f}"
    if ax >= 100:
        return f"{x:,.0f}"
    if ax >= 10:
        return f"{x:,.1f}"
    return f"{x:,.2f}"


def add_derived(store_summary):
    """Menambah metrik turunan: speedup dan efisiensi E7 (relatif local[1])."""
    summ = dict(store_summary)
    base = summ.get(("E7", "", "local[1]", "total_s"))
    if base:
        for (exp, ser, var, met), st in list(summ.items()):
            if exp == "E7" and met == "total_s" and st["median"] > 0:
                speedup = base["median"] / st["median"]
                cores = int(var.strip("local[]")) if var.strip("local[]").isdigit() else 1
                summ[(exp, ser, var, "speedup")] = {"median": speedup, "min": speedup, "max": speedup, "n": st["n"]}
                summ[(exp, ser, var, "efisiensi")] = {"median": speedup / cores, "min": speedup / cores,
                                                       "max": speedup / cores, "n": st["n"]}
    return summ


def experiment_table(store, exp):
    """Daftar baris tabel ringkasan (median) untuk satu eksperimen."""
    summ = add_derived(store.summary())
    spec = EXPERIMENTS[exp]
    keys = [k for k in summ if k[0] == exp]
    series = _ordered(k[1] for k in keys)
    variants = _ordered(k[2] for k in keys)
    rows = []
    for ser in series:
        for var in variants:
            if not any(k[1] == ser and k[2] == var for k in keys):
                continue
            row = {"series": ser, "variant": var}
            n = 0
            for met in spec["metrics"]:
                st = summ.get((exp, ser, var, met))
                row[met] = st["median"] if st else None
                n = max(n, st["n"] if st else 0)
            row["n"] = n
            rows.append(row)
    return rows


def print_table(store, exp):
    rows = experiment_table(store, exp)
    spec = EXPERIMENTS[exp]
    print(spec["judul"])
    if not rows:
        print("  (belum ada data)\n")
        return
    has_series = any(r["series"] for r in rows)
    head = (["engine"] if has_series else []) + ["variasi"] + spec["metrics"] + ["n"]
    body = [([r["series"]] if has_series else []) + [r["variant"]] +
            [_fmt(r[m]) for m in spec["metrics"]] + [str(r["n"])] for r in rows]
    n_text = 2 if has_series else 1
    widths = [max(len(str(c)) for c in col) for col in zip(head, *body)]

    def line(cells):
        return "  " + "  ".join(c.ljust(w) if i < n_text else c.rjust(w)
                                for i, (c, w) in enumerate(zip(cells, widths)))
    print(line(head))
    for cells in body:
        print(line(cells))
    print()


def plot_experiment(store, exp, out_path=None, show=True):
    """Grafik batang (median, garis = rentang min-max antar ulangan)."""
    import matplotlib.pyplot as plt
    spec = EXPERIMENTS[exp]
    metric = spec["chart"]
    summ = store.summary()
    keys = [k for k in summ if k[0] == exp and k[3] == metric]
    if not keys:
        print(f"{exp}: belum ada data, grafik dilewati.")
        return None
    series = _ordered(k[1] for k in keys)
    variants = _ordered(k[2] for k in keys)
    width = 0.8 / len(series)
    fig, ax = plt.subplots(figsize=(max(6.5, 1.5 * len(variants) + 2.5), 4.4))
    for i, ser in enumerate(series):
        color = SERIES_COLORS[i % len(SERIES_COLORS)]
        labelled = False
        for j, var in enumerate(variants):
            st = summ.get((exp, ser, var, metric))
            if not st:
                continue
            x = j + (i - (len(series) - 1) / 2) * width
            ok = summ.get((exp, ser, var, "status_ok"))
            failed = ok is not None and ok["median"] < 1
            ax.bar(x, st["median"], width * 0.92, color="white" if failed else color,
                   edgecolor=color, linewidth=1.5, hatch="///" if failed else None,
                   label=(ser if ser and not labelled else None), zorder=2)
            labelled = True
            if st["n"] > 1 and st["max"] > st["min"]:
                ax.vlines(x, st["min"], st["max"], color=TEXT_SECONDARY, linewidth=1, zorder=3)
            text = "OOM" if failed else _fmt(st["median"])
            ax.annotate(text, (x, st["max"]), xytext=(0, 3), textcoords="offset points",
                        ha="center", va="bottom", fontsize=8.5,
                        color=TEXT_PRIMARY, fontweight="bold" if failed else "normal")
    ax.set_xticks(range(len(variants)))
    ax.set_xticklabels(variants, color=TEXT_PRIMARY)
    ax.set_ylabel(spec["ylabel"], color=TEXT_SECONDARY)
    ax.set_title(spec["judul"], color=TEXT_PRIMARY, fontsize=11, loc="left")
    if spec.get("log"):
        ax.set_yscale("log")
    ax.grid(axis="y", color=GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#bbbbbb")
    ax.tick_params(colors=TEXT_SECONDARY)
    ax.margins(y=0.15)
    if any(series):
        ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    if out_path:
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        fig.savefig(out_path, dpi=150)
    if show:
        plt.show()
    else:
        plt.close(fig)
    return out_path


def write_markdown(store, path, env=None):
    """Menulis ringkasan semua eksperimen sebagai tabel markdown (bahan laporan)."""
    lines = ["# Ringkasan Hasil Benchmark", ""]
    if env:
        lines += ["| Lingkungan | Nilai |", "|---|---|"]
        lines += [f"| {k} | {v} |" for k, v in env.items()]
        lines.append("")
    lines += ["Nilai di tabel adalah **median** dari semua ulangan (kolom n).", ""]
    for exp, spec in EXPERIMENTS.items():
        rows = experiment_table(store, exp)
        if not rows:
            continue
        has_series = any(r["series"] for r in rows)
        head = (["Engine"] if has_series else []) + ["Variasi"] + spec["metrics"] + ["n"]
        lines += [f"## {spec['judul']}", "",
                  "| " + " | ".join(head) + " |",
                  "|" + "---|" * len(head)]
        for r in rows:
            cells = ([r["series"]] if has_series else []) + [r["variant"]] + \
                    [_fmt(r[m]) for m in spec["metrics"]] + [str(r["n"])]
            lines.append("| " + " | ".join(cells) + " |")
        lines.append("")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    return path


# ---------------------------------------------------------------------------
# 11. CLI
# ---------------------------------------------------------------------------

def _emit(result):
    print("RESULT " + json.dumps(result), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Job pipeline proyek Big Data")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("build-silver")
    p.add_argument("--driver-memory", default="8g")

    p = sub.add_parser("pandas-job")
    p.add_argument("--input", nargs="+", required=True)

    p = sub.add_parser("spark-csv-job")
    p.add_argument("--master", default="local[*]")
    p.add_argument("--driver-memory", default="4g")
    p.add_argument("--input", nargs="+", required=True)

    p = sub.add_parser("spark-parquet-job")
    p.add_argument("--master", default="local[*]")
    p.add_argument("--driver-memory", default="4g")
    p.add_argument("--silver", default=SILVER_LOCAL)

    args = parser.parse_args(argv)
    if args.cmd == "build-silver":
        _emit(build_silver(args.driver_memory))
    elif args.cmd == "pandas-job":
        _emit(pandas_job(args.input))
    elif args.cmd == "spark-csv-job":
        _emit(spark_csv_job(args.master, args.input, args.driver_memory))
    elif args.cmd == "spark-parquet-job":
        _emit(spark_parquet_job(args.master, args.driver_memory, args.silver))


if __name__ == "__main__":
    main()
