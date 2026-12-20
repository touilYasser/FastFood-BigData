"""Test local du pipeline de la Partie 6 sur une source FICHIERS (Kafka n'est pas disponible ici).
On découpe l'historique (dans l'ordre d'arrivée) en petits fichiers lus un par micro-batch : le
watermark avance comme en production. Mêmes fonctions que le pipeline Kafka."""
import glob, json, os, shutil, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pyspark.sql import functions as F
from common import ORDER_SCHEMA, PATH_HISTORY, get_spark, read_restaurants, with_event_time
from streaming_lib import (cancel_rate_sliding, clean_stream, courier_sessions, kpi_tumbling_10min)

DEDUP = os.getenv("DEDUP", "within_watermark")
WM = os.getenv("WATERMARK", "10 minutes")
N_CHUNKS = int(os.getenv("N_CHUNKS", "250"))
BASE = "/tmp/stream_test"
shutil.rmtree(BASE, ignore_errors=True)
os.makedirs(f"{BASE}/in")

lines = open(PATH_HISTORY, encoding="utf-8").read().splitlines()
size = -(-len(lines) // N_CHUNKS)
for i in range(N_CHUNKS):
    with open(f"{BASE}/in/part-{i:04d}.json", "w") as f:
        f.write("\n".join(lines[i * size:(i + 1) * size]) + "\n")
    # Spark trie les fichiers par date de modification (précision : la milliseconde) : on force
    # un ordre strict, sinon les fichiers créés dans la même ms sont lus dans le désordre.
    os.utime(f"{BASE}/in/part-{i:04d}.json", (1_700_000_000 + i, 1_700_000_000 + i))

spark = get_spark("test-streaming", {"spark.sql.streaming.noDataMicroBatches.enabled": "true"})
restaurants = read_restaurants(spark)
src = spark.readStream.schema(ORDER_SCHEMA).option("maxFilesPerTrigger", 1).json(f"{BASE}/in")
parsed = with_event_time(src).filter(F.col("order_id").isNotNull())
clean = clean_stream(parsed, restaurants, WM, DEDUP)

def run(df, name, mode="append", fmt="parquet", part=None):
    w = (df.writeStream.format(fmt).outputMode(mode).trigger(availableNow=True)
           .option("checkpointLocation", f"{BASE}/ckpt/{name}"))
    if part:
        w = w.partitionBy(*part)
    return w.start(f"{BASE}/out/{name}")

ONLY = os.getenv("ONLY", "silver,kpi,cancel,sessions").split(",")
builders = {"silver": lambda: run(clean, "silver", part=["city", "event_date"]),
            "kpi": lambda: run(kpi_tumbling_10min(clean), "kpi"),
            "cancel": lambda: run(cancel_rate_sliding(clean), "cancel"),
            "sessions": lambda: run(courier_sessions(clean), "sessions")}
qs = [builders[k]() for k in ONLY]
for q in qs:
    q.awaitTermination()
print("batches silver:", qs[0].recentProgress and len(qs[0].recentProgress))

# --------- vérifications ---------
hist = with_event_time(spark.read.schema(ORDER_SCHEMA).json(PATH_HISTORY))
expected = hist.dropDuplicates(["order_id", "status"]).count()
silver = spark.read.parquet(f"{BASE}/out/silver")
n, nd = silver.count(), silver.select("order_id", "status").distinct().count()
print(f"[{DEDUP}, wm={WM}] attendu(batch)={expected} | silver={n} | distincts={nd} | doublons={n - nd} | "
      f"événements perdus par le watermark={expected - n} ({(expected - n) / expected:.2%})")
assert n == nd, "il ne doit rester aucun doublon"
print("silver colonnes:", silver.columns)
print("distance_band:", {r[0]: r[1] for r in silver.groupBy("distance_band").count().collect()})
print("catégories 'inconnu':", silver.filter("category='inconnu'").count())

if "kpi" not in ONLY: sys.exit(0)
kpi = spark.read.parquet(f"{BASE}/out/kpi")
print("KPI tumbling : fenêtres x villes =", kpi.count()); kpi.orderBy("window_start", "city").show(5, truncate=False)
# comparaison avec le batch exact sur les mêmes fenêtres finalisées
batch = (hist.dropDuplicates(["order_id", "status"]).groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
             .agg(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))).alias("ca_batch"),
                  F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("cmd_batch"))
             .select(F.col("w.start").alias("window_start"), "city", "ca_batch", "cmd_batch"))
cmp = kpi.join(batch, ["window_start", "city"])
s = cmp.agg(F.sum("ca_mad"), F.sum("ca_batch"), F.sum("nb_commandes"), F.sum("cmd_batch")).first()
print(f"fenêtres finalisées comparées au batch : CA stream={s[0]:.0f} vs batch={s[1]:.0f} ({s[0]/s[1]-1:+.2%}) ; "
      f"commandes stream={s[2]} vs batch={s[3]} ({s[2]/s[3]-1:+.2%})")
if "cancel" not in ONLY: sys.exit(0)
c = spark.read.parquet(f"{BASE}/out/cancel"); print("fenêtres glissantes :", c.count()); c.orderBy("window_start").show(3)
ss = spark.read.parquet(f"{BASE}/out/sessions"); print("sessions livreurs :", ss.count()); ss.show(3, truncate=False)
ss.select(F.round(F.avg("duree_active_min"), 1), F.max("duree_active_min")).show()
