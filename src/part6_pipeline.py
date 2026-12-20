"""Partie 6 - Pipeline de production Spark-Kafka : Bronze -> Silver -> Gold.

  python3 /workspace/src/part6_pipeline.py --starting-offsets earliest

Requêtes (un checkpoint chacune, sous lake/checkpoints/part6/) :
  silver    flux nettoyé + enrichi            -> Parquet lake/silver/orders_clean/ (city, event_date)
  gold_kpi  tumbling 10 min par ville          -> Delta   lake/gold/kpi_city_10min/
  gold_cancel  sliding 10 min / pas 5 min      -> Delta   lake/gold/cancel_rate_sliding/
  gold_sessions session_window 5 min / livreur -> Delta   lake/gold/courier_sessions/

Les fenêtres sont émises en mode append : une fenêtre n'est écrite que lorsque le watermark
a dépassé sa fin (>= 10 min après la fin de la fenêtre). Prévoir ~25 min avant les premières lignes Gold
avec le watermark par défaut ; --watermark "2 minutes" accélère une démonstration (au prix de plus
d'événements tardifs écartés).
"""
import argparse
import time

from common import (LAKE, PATH_CHECKPOINTS, PATH_GOLD_KPI, PATH_SILVER_STREAM, banner, get_spark,
                    read_restaurants)
from streaming_lib import (cancel_rate_sliding, clean_stream, courier_sessions, kpi_tumbling_10min,
                           make_offset_listener, parse_orders, read_kafka)

ap = argparse.ArgumentParser()
ap.add_argument("--starting-offsets", default="earliest", help="1er démarrage uniquement ; ensuite : checkpoint")
ap.add_argument("--trigger", default="10 seconds")
ap.add_argument("--watermark", default="10 minutes")
ap.add_argument("--dedup", default="within_watermark", choices=["within_watermark", "with_event_time", "strict"])
ap.add_argument("--max-offsets", type=int, default=0, help="maxOffsetsPerTrigger (0 = illimité)")
ap.add_argument("--queries", default="silver,gold_kpi,gold_cancel,gold_sessions")
ap.add_argument("--duration", type=int, default=0, help="arrêt après N secondes (0 = jusqu'à Ctrl+C)")
args = ap.parse_args()

spark = get_spark("FastFood-Part6-Production", {"spark.sql.streaming.stateStore.maintenanceInterval": "30s"})
spark.streams.addListener(make_offset_listener("spark-part6-monitor"))   # visible avec kafka-consumer-groups.sh

restaurants = read_restaurants(spark)                                    # table statique (200 lignes)
parsed = parse_orders(read_kafka(spark, args.starting_offsets, args.max_offsets or None))
clean = clean_stream(parsed, restaurants, args.watermark, args.dedup)    # watermark + dédoublonnage + jointure

ck = lambda n: f"{PATH_CHECKPOINTS}/part6/{n}"
trig = {"processingTime": args.trigger}
wanted = set(args.queries.split(","))
queries = []

if "silver" in wanted:
    queries.append(clean.writeStream.queryName("silver").format("parquet").outputMode("append")
                        .partitionBy("city", "event_date").option("path", PATH_SILVER_STREAM)
                        .option("checkpointLocation", ck("silver")).trigger(**trig).start())
if "gold_kpi" in wanted:
    queries.append(kpi_tumbling_10min(clean).writeStream.queryName("gold_kpi").format("delta").outputMode("append")
                        .option("path", PATH_GOLD_KPI).option("checkpointLocation", ck("gold_kpi")).trigger(**trig).start())
if "gold_cancel" in wanted:
    queries.append(cancel_rate_sliding(clean).writeStream.queryName("gold_cancel").format("delta").outputMode("append")
                        .option("path", f"{LAKE}/gold/cancel_rate_sliding").option("checkpointLocation", ck("gold_cancel"))
                        .trigger(**trig).start())
if "gold_sessions" in wanted:
    queries.append(courier_sessions(clean).writeStream.queryName("gold_sessions").format("delta").outputMode("append")
                        .option("path", f"{LAKE}/gold/courier_sessions").option("checkpointLocation", ck("gold_sessions"))
                        .trigger(**trig).start())

banner("Pipeline Bronze -> Silver -> Gold démarré")
for q in queries:
    print(f"  {q.name:<14} id={q.id}  runId={q.runId}")
print("Si ce n'est pas le 1er démarrage, la reprise se fait à l'offset du checkpoint "
      f"({PATH_CHECKPOINTS}/part6/*/offsets), quel que soit --starting-offsets.\n")

t0 = time.time()
try:
    while any(q.isActive for q in queries):
        time.sleep(20)
        for q in queries:
            p = q.lastProgress
            if p:
                src = p["sources"][0]
                print(f"[suivi] {q.name:<14} batch={p['batchId']:<5} lignes={p['numInputRows']:<6} "
                      f"start={src.get('startOffset')} end={src.get('endOffset')} wm={p.get('eventTime', {}).get('watermark')}")
        if args.duration and time.time() - t0 >= args.duration:
            break
    for q in queries:                       # une requête tombée : afficher la cause
        if q.exception():
            print(f"[ERREUR] {q.name}: {q.exception()}")
except KeyboardInterrupt:
    print("\nArrêt demandé : arrêt propre des requêtes (le checkpoint conserve les offsets).")
finally:
    for q in queries:
        if q.isActive:
            q.stop()
    spark.stop()
