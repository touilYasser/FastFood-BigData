"""
common.py - configuration et utilitaires partagés par toutes les parties du projet.

Variables d'environnement (valeurs par défaut = environnement Docker Compose) :
  LAKE_URI         s3a://lake                  racine du Data Lake (un chemin local fonctionne aussi)
  SPARK_MASTER     spark://spark-master:7077   (local[2] pour tester sans cluster)
  KAFKA_BOOTSTRAP  kafka:9092
  SPARK_PACKAGES   liste Maven séparée par des virgules ("" = aucun package, mode test local)
  UI_HOLD          secondes pendant lesquelles garder la Spark UI ouverte en fin de script
"""
import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql import types as T

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
SPARK_VERSION = "3.5.3"
LAKE = os.getenv("LAKE_URI", "s3a://lake").rstrip("/")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
RESULTS_DIR = Path(os.getenv("RESULTS_DIR", Path(__file__).resolve().parent.parent / "results"))

# Chemins du Data Lake (organisation imposée par l'énoncé)
PATH_HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"
PATH_RESTAURANTS = f"{LAKE}/reference/restaurants.json"
PATH_BRONZE_STREAM = f"{LAKE}/bronze/orders_raw"
PATH_SILVER_HISTORY = f"{LAKE}/silver/orders_history"
PATH_SILVER_STREAM = f"{LAKE}/silver/orders_clean"
PATH_GOLD_KPI = f"{LAKE}/gold/kpi_city_10min"
PATH_CHECKPOINTS = f"{LAKE}/checkpoints"

# Packages Maven (compatibles Spark 3.5.3 / Scala 2.12)
PKG_KAFKA = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"
PKG_DELTA = "io.delta:delta-spark_2.12:3.2.1"
PKG_S3 = ["org.apache.hadoop:hadoop-aws:3.3.4", "com.amazonaws:aws-java-sdk-bundle:1.12.262"]
PKG_GRAPHFRAMES = "graphframes:graphframes:0.8.3-spark3.5-s_2.12"
DEFAULT_PACKAGES = [PKG_KAFKA, PKG_DELTA, *PKG_S3, PKG_GRAPHFRAMES]

# --------------------------------------------------------------------------
# Schémas explicites (jamais d'inférence)
# --------------------------------------------------------------------------
ORDER_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("restaurant_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("amount_mad", T.DoubleType()),
    T.StructField("items_count", T.IntegerType()),
    T.StructField("distance_km", T.DoubleType()),
    T.StructField("courier_id", T.StringType()),
    T.StructField("event_time", T.StringType()),   # ISO 8601 UTC, converti en timestamp ensuite
])

RESTAURANT_SCHEMA = T.StructType([
    T.StructField("restaurant_id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
])


# --------------------------------------------------------------------------
# SparkSession
# --------------------------------------------------------------------------
def get_spark(app_name, extra_conf=None):
    """SparkSession connectée au cluster standalone, configurée pour MinIO (S3A),
    Kafka, Delta Lake et GraphFrames. Fuseau UTC pour des fenêtres reproductibles."""
    env_pk = os.getenv("SPARK_PACKAGES")
    packages = DEFAULT_PACKAGES if env_pk is None else [p for p in env_pk.split(",") if p]

    b = SparkSession.builder.appName(app_name).master(SPARK_MASTER)
    if packages:
        b = (b.config("spark.jars.packages", ",".join(packages))
              .config("spark.jars.repositories", "https://repos.spark-packages.org"))
    if os.getenv("SPARK_IVY"):
        b = b.config("spark.jars.ivy", os.environ["SPARK_IVY"])

    # Pilote dans le conteneur Jupyter : les executors doivent pouvoir le joindre
    if SPARK_MASTER.startswith("spark://"):
        b = (b.config("spark.driver.host", os.getenv("DRIVER_HOST", "jupyter"))
              .config("spark.driver.bindAddress", "0.0.0.0")
              .config("spark.driver.port", "7078")
              .config("spark.blockManager.port", "7079")
              .config("spark.executor.memory", "1g")
              .config("spark.cores.max", "4"))          # 2 workers x 2 cœurs

    # MinIO via S3A
    if LAKE.startswith("s3a://"):
        b = (b.config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
              .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
              .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
              .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))

    # Delta Lake
    if any(p.startswith("io.delta:") for p in packages):
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog",
                      "org.apache.spark.sql.delta.catalog.DeltaCatalog"))

    b = (b.config("spark.sql.session.timeZone", "UTC")
          .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
          .config("spark.ui.showConsoleProgress", "false"))
    for k, v in (extra_conf or {}).items():
        b = b.config(k, v)

    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # Les UDF Python référencent ce module : les executors doivent pouvoir l'importer
    spark.sparkContext.addPyFile(str(Path(__file__).resolve()))
    return spark


def hold_ui():
    """Garde la Spark UI (port 4040) ouverte pour les captures d'écran (UI_HOLD=secondes)."""
    secs = int(os.getenv("UI_HOLD", "0"))
    if secs:
        print(f"\n[UI] Spark UI ouverte pendant {secs} s : http://localhost:4040 (Ctrl+C pour quitter)")
        try:
            time.sleep(secs)
        except KeyboardInterrupt:
            pass


# --------------------------------------------------------------------------
# Transformations partagées (Parties 3, 5 et 6)
# --------------------------------------------------------------------------
def with_event_time(df):
    """Convertit event_time (chaîne ISO 8601) en TimestampType."""
    return df.withColumn("event_time", F.to_timestamp("event_time"))


def distance_band_expr(col):
    """Version native (sans UDF) : court (< 2 km), moyen (2 à 5 km), long (> 5 km)."""
    c = F.col(col) if isinstance(col, str) else col
    return (F.when(c < 2, "court").when(c <= 5, "moyen").otherwise("long"))


def _distance_band_py(d):
    if d is None:
        return None
    return "court" if d < 2 else ("moyen" if d <= 5 else "long")


distance_band_udf = F.udf(_distance_band_py, T.StringType())


def read_restaurants(spark):
    return spark.read.schema(RESTAURANT_SCHEMA).json(PATH_RESTAURANTS)


def enrich_with_restaurants(df, restaurants):
    """Jointure gauche (broadcast) avec le référentiel : les restaurants absents du
    référentiel (~0,2 % des commandes) sont conservés avec la catégorie 'inconnu'."""
    r = restaurants.select("restaurant_id", F.col("name").alias("restaurant_name"), "category")
    return (df.join(F.broadcast(r), "restaurant_id", "left")
              .withColumn("category", F.coalesce("category", F.lit("inconnu"))))


# --------------------------------------------------------------------------
# Mesures et résultats (alimentent le rapport)
# --------------------------------------------------------------------------
def bench(fn, repeat=3):
    """Exécute fn() plusieurs fois et renvoie (dernier résultat, meilleur temps, tous les temps)."""
    times, out = [], None
    for _ in range(repeat):
        t0 = time.perf_counter()
        out = fn()
        times.append(round(time.perf_counter() - t0, 3))
    return out, min(times), times


def save_result(name, obj):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / f"{name}.json").write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str),
                                              encoding="utf-8")


def record_timing(key, value):
    """Fusionne une mesure dans results/timings.json (comparaison RDD / DataFrame)."""
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    p = RESULTS_DIR / "timings.json"
    data = json.loads(p.read_text()) if p.exists() else {}
    data[key] = value
    p.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def banner(title):
    print("\n" + "=" * 78 + f"\n{title}\n" + "=" * 78)
