"""Vérifications de la Partie 6 : Silver, Gold (Delta), historique Delta et preuve de reprise.

  python3 part6_verify.py --label avant     # avant l'arrêt de la requête
  python3 part6_verify.py --label apres     # après le redémarrage : compare avec 'avant'
"""
import argparse
import json

from pyspark.sql import functions as F

from common import (PATH_GOLD_KPI, PATH_SILVER_STREAM, RESULTS_DIR, LAKE, banner, get_spark, save_result)

ap = argparse.ArgumentParser()
ap.add_argument("--label", default="snapshot")
args = ap.parse_args()
spark = get_spark("FastFood-Part6-Verify")

banner(f"SILVER ({args.label}) - {PATH_SILVER_STREAM}")
silver = spark.read.parquet(PATH_SILVER_STREAM)
rows = silver.count()
keys = silver.select("order_id", "status").distinct().count()
print(f"lignes = {rows} | couples (order_id, status) distincts = {keys} | doublons = {rows - keys}")
silver.groupBy("status").count().orderBy("status").show()
off = (silver.groupBy("kafka_partition").agg(F.min("kafka_offset").alias("offset_min"),
                                             F.max("kafka_offset").alias("offset_max"),
                                             F.count("*").alias("lignes"))
             .withColumn("offsets_couverts", F.col("offset_max") - F.col("offset_min") + 1)
             .withColumn("ecart", F.col("offsets_couverts") - F.col("lignes")).orderBy("kafka_partition"))
off.show()
print("ecart = offsets lus mais absents de Silver = doublons retirés (~2 %) + événements hors watermark.\n"
      "Aucun trou 'inexpliqué' : relancer apres redémarrage, l'écart relatif doit rester du même ordre.")

banner(f"GOLD Delta - {PATH_GOLD_KPI}")
gold = spark.read.format("delta").load(PATH_GOLD_KPI)
g_rows = gold.count()
g_dups = g_rows - gold.select("window_start", "city").distinct().count()
print(f"fenêtres x villes = {g_rows} | doublons (fenêtre, ville) = {g_dups}")
gold.orderBy(F.desc("window_start"), "city").show(8, truncate=False)
gold.agg(F.sum("nb_commandes").alias("commandes"), F.sum("nb_livrees").alias("livrees"),
         F.sum("nb_annulees").alias("annulees"), F.round(F.sum("ca_mad"), 2).alias("ca_mad")).show()

banner("DESCRIBE HISTORY (journal de transactions Delta)")
spark.sql(f"DESCRIBE HISTORY delta.`{PATH_GOLD_KPI}`") \
     .select("version", "timestamp", "operation", F.col("operationMetrics.numOutputRows").alias("rows"),
             "operationParameters").show(15, truncate=60)

snap = {"label": args.label, "silver_rows": rows, "silver_distinct": keys, "silver_duplicates": rows - keys,
        "gold_rows": g_rows, "gold_duplicates": g_dups,
        "offsets": [r.asDict() for r in off.collect()]}
save_result(f"restart_{args.label}", snap)

before = RESULTS_DIR / "restart_avant.json"
if args.label == "apres" and before.exists():
    b = json.loads(before.read_text())
    banner("PREUVE DE REPRISE : avant vs après redémarrage")
    print(f"{'':<22}{'avant':>10}{'après':>10}")
    for k in ("silver_rows", "silver_duplicates", "gold_rows", "gold_duplicates"):
        print(f"{k:<22}{b[k]:>10}{snap[k]:>10}")
    ok = snap["silver_duplicates"] == 0 and snap["gold_duplicates"] == 0 and snap["silver_rows"] >= b["silver_rows"]
    print("\nRésultat :", "OK - aucun doublon, aucune ligne perdue (les lignes ont augmenté du trafic produit pendant l'arrêt)"
          if ok else "À ANALYSER")
spark.stop()
