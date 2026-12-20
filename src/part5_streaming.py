"""Partie 5 - Structured Streaming depuis Kafka.

  producteur : python producer.py --mode kafka --rate 20 --bootstrap kafka:9092
  pipeline   : python3 /workspace/src/part5_streaming.py [--duration 300]

Requêtes lancées en parallèle (une seule application Spark, un checkpoint par requête) :
  1. console_raw   flux brut typé               -> console, append
  2. bronze_raw    JSON bruts + méta Kafka      -> lake/bronze/orders_raw/  (checkpoint dédié)
  3. counts        commandes par ville/statut   -> console, complete
  4. windowed      fenêtres 10 min + watermark  -> console, update
  5. late_events   détecteur d'événements tardifs (foreachBatch) pour illustrer le watermark
"""
import argparse
import time

from pyspark.sql import functions as F

from common import PATH_BRONZE_STREAM, PATH_CHECKPOINTS, banner, get_spark
from streaming_lib import make_offset_listener, parse_orders, read_kafka

ap = argparse.ArgumentParser()
ap.add_argument("--starting-offsets", default="latest", help="latest (défaut) ou earliest ; 1er démarrage seulement")
ap.add_argument("--trigger", default="10 seconds", help="intervalle des micro-batches")
ap.add_argument("--watermark", default="10 minutes")
ap.add_argument("--duration", type=int, default=0, help="arrêt après N secondes (0 = jusqu'à Ctrl+C)")
ap.add_argument("--reset", action="store_true", help="(information) supprimez lake/checkpoints/part5 pour repartir de zéro")
args = ap.parse_args()
WM_SECONDS = int(float(args.watermark.split()[0]) * (60 if "minute" in args.watermark else 1))

spark = get_spark("FastFood-Part5-Streaming", {"spark.sql.streaming.metricsEnabled": "true"})
spark.streams.addListener(make_offset_listener("spark-part5-monitor"))

raw = read_kafka(spark, args.starting_offsets)
orders = parse_orders(raw)                       # 2. from_json avec le schéma de la Partie 3
ck = lambda name: f"{PATH_CHECKPOINTS}/part5/{name}"
queries = []

# 3. flux brut -> console (append)
queries.append(
    orders.select("order_id", "city", "status", "amount_mad", "courier_id", "event_time", "kafka_partition", "kafka_offset")
          .writeStream.queryName("console_raw").format("console").outputMode("append")
          .option("numRows", 8).option("truncate", "false")
          .trigger(processingTime=args.trigger).start())

# 4. flux brut JSON -> Bronze (valeur Kafka telle quelle + métadonnées d'offset)
bronze = raw.select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                    F.col("timestamp").alias("kafka_timestamp"), F.col("value").cast("string").alias("value"))
queries.append(
    bronze.writeStream.queryName("bronze_raw").format("json").outputMode("append")
          .option("path", PATH_BRONZE_STREAM).option("checkpointLocation", ck("bronze_raw"))
          .trigger(processingTime=args.trigger).start())

# 5. commandes par ville et par statut -> console (complete : la table de résultats entière est ré-affichée)
queries.append(
    orders.groupBy("city", "status").count().orderBy("city", "status")
          .writeStream.queryName("counts").format("console").outputMode("complete")
          .option("truncate", "false").option("numRows", 20)
          .trigger(processingTime=args.trigger).start())

# 6. watermark + fenêtres de 10 min (update : seules les fenêtres modifiées sont affichées)
windowed = (orders.withWatermark("event_time", args.watermark)
                  .groupBy(F.window("event_time", "10 minutes"), "city").count())
queries.append(
    windowed.select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "city", "count")
            .writeStream.queryName("windowed").format("console").outputMode("update")
            .option("truncate", "false").option("numRows", 12)
            .trigger(processingTime=args.trigger).start())

# 6 (suite). Détecteur d'événements tardifs, calqué sur la règle du watermark :
#   watermark(batch N) = max(event_time des batches < N) - délai ; un événement dont l'event_time est
#   inférieur au watermark est ignoré par les agrégations fenêtrées dont la fenêtre est déjà fermée.
state = {"max_event": None}

def detect_late(batch_df, batch_id):
    rows = batch_df.select("order_id", "status", "city", "event_time").collect()
    if not rows:
        return
    prev = state["max_event"]
    if prev is not None:
        wm = prev.timestamp() - WM_SECONDS
        for r in rows:
            if r["event_time"].timestamp() < wm:
                lag = (prev - r["event_time"]).total_seconds() / 60
                print(f"[batch {batch_id}] ÉVÉNEMENT TARDIF {r['order_id']} {r['status']:<9} {r['city']:<10} "
                      f"event_time={r['event_time']:%H:%M:%S}  watermark={wm_str(wm)}  retard={lag:.1f} min "
                      f"-> hors watermark : ignoré par les fenêtres déjà closes")
    mx = max(r["event_time"] for r in rows)
    state["max_event"] = mx if prev is None else max(prev, mx)

def wm_str(ts):
    return time.strftime("%H:%M:%S", time.gmtime(ts))

queries.append(
    orders.writeStream.queryName("late_events").foreachBatch(detect_late)
          .option("checkpointLocation", ck("late_events")).trigger(processingTime=args.trigger).start())

banner("Requêtes actives")
for q in queries:
    print(f"  {q.name:<12} id={q.id}")
print("Spark UI : http://localhost:4040 (onglet Structured Streaming)  |  Ctrl+C pour arrêter\n")

t0 = time.time()
try:
    while any(q.isActive for q in queries):
        time.sleep(30)
        for q in queries:
            if q.name == "windowed" and q.lastProgress:
                p = q.lastProgress
                print(f"[suivi] batch={p['batchId']} lignes={p['numInputRows']} débit_traité={p.get('processedRowsPerSecond', 0):.1f}/s "
                      f"eventTime={p.get('eventTime')}")
        if args.duration and time.time() - t0 >= args.duration:
            break
except KeyboardInterrupt:
    pass
finally:
    for q in queries:
        if q.isActive:
            q.stop()
    spark.stop()
