"""
Partie 2 - Traitement batch avec SparkCore (RDD) sur l'historique de commandes.

Note qualité des données : le générateur produit ~2 % de doublons (même order_id et même
status). Sans dédoublonnage, le CA est surévalué : on calcule donc les deux versions.
"""
import json
from operator import add

from common import PATH_HISTORY, banner, bench, get_spark, hold_ui, record_timing, save_result

spark = get_spark("FastFood-Part2-RDD")
sc = spark.sparkContext


def delivered_rdd(dedup=True):
    """textFile -> map(json.loads) -> filter(DELIVERED) [-> dédoublonnage par order_id]."""
    rdd = (sc.textFile(PATH_HISTORY)                      # transformation (lazy)
             .map(json.loads)                             # transformation
             .filter(lambda o: o["status"] == "DELIVERED"))  # transformation
    if dedup:  # un seul DELIVERED par commande : on garde un exemplaire par order_id
        rdd = rdd.map(lambda o: (o["order_id"], o)).reduceByKey(lambda a, b: a).values()
    return rdd


def analysis(delivered):
    # 3. CA total par ville : map + reduceByKey
    ca = (delivered.map(lambda o: (o["city"], o["amount_mad"]))
                   .reduceByKey(add))
    # 4. panier moyen : (somme, nombre) en UN passage avec aggregateByKey
    avg = (delivered.map(lambda o: (o["city"], o["amount_mad"]))
                    .aggregateByKey((0.0, 0),
                                    lambda acc, v: (acc[0] + v, acc[1] + 1),   # seqOp  (dans la partition)
                                    lambda a, b: (a[0] + b[0], a[1] + b[1]))   # combOp (entre partitions)
                    .mapValues(lambda s: (s[0], s[1], s[0] / s[1])))
    # 5. top 5 restaurants par nombre de commandes livrées
    top = (delivered.map(lambda o: (o["restaurant_id"], 1))
                    .reduceByKey(add))
    return ca, avg, top


def stage_count(group):
    tr = sc.statusTracker()
    stages = set()
    for j in tr.getJobIdsForGroup(group):
        stages.update(tr.getJobInfo(j).stageIds)
    return len(tr.getJobIdsForGroup(group)), len(stages)


banner("PARTIE 2 - Qualité : doublons dans les DELIVERED")
n_raw = delivered_rdd(dedup=False).count()
n_unique = delivered_rdd(dedup=True).count()
print(f"Événements DELIVERED bruts : {n_raw}  |  commandes livrées uniques : {n_unique}  "
      f"|  doublons écartés : {n_raw - n_unique}")

# ---- Calculs (avec cache : le RDD 'delivered' est réutilisé par 3 actions) -------------
delivered = delivered_rdd(dedup=True).cache()
ca_rdd, avg_rdd, top_rdd = analysis(delivered)

sc.setJobGroup("p2-ca", "P2 - CA par ville")
ca = sorted(ca_rdd.collect(), key=lambda kv: -kv[1])                 # ACTION
sc.setJobGroup("p2-avg", "P2 - panier moyen")
avg = {c: v for c, v in avg_rdd.collect()}                          # ACTION
sc.setJobGroup("p2-top5", "P2 - top 5 restaurants")
top5 = top_rdd.takeOrdered(5, key=lambda kv: (-kv[1], kv[0]))       # ACTION

banner("Chiffre d'affaires et panier moyen par ville (commandes livrées uniques)")
print(f"{'Ville':<12}{'Commandes':>10}{'CA (MAD)':>14}{'Panier moyen':>15}")
table = []
for city, total in ca:
    s, n, m = avg[city]
    print(f"{city:<12}{n:>10}{total:>14,.2f}{m:>15,.2f}")
    table.append({"city": city, "orders": n, "revenue_mad": round(total, 2), "avg_basket_mad": round(m, 2)})

banner("Top 5 des restaurants (nombre de commandes livrées)")
for rid, n in top5:
    print(f"  {rid}  {n}")

# CA brut (avec doublons) pour mesurer l'erreur évitée
ca_brut = dict(delivered_rdd(dedup=False).map(lambda o: (o["city"], o["amount_mad"])).reduceByKey(add).collect())
print("\nSurévaluation du CA si l'on ne dédoublonne pas :")
for r in table:
    print(f"  {r['city']:<12} brut {ca_brut[r['city']]:>12,.2f}  vs  unique {r['revenue_mad']:>12,.2f}")

banner("Lineage (toDebugString) du RDD 'CA par ville'")
print(ca_rdd.toDebugString().decode())
print("\nTransformations (lazy)  : textFile, map, filter, reduceByKey, aggregateByKey, mapValues, values, cache")
print("Actions (déclenchent un job) : count, collect, takeOrdered")

# ---- Stages / jobs pour le rapport ------------------------------------------------------
stats = {}
for g in ("p2-ca", "p2-avg", "p2-top5"):
    j, s = stage_count(g)
    stats[g] = {"jobs": j, "stages": s}
print("\nJobs / stages (Spark UI > onglet Jobs) :", stats)

# ---- Benchmark (sans cache, pipeline complet depuis le fichier) --------------------------
def full_run():
    d = delivered_rdd(dedup=True)
    c, a, t = analysis(d)
    return c.collect(), a.collect(), t.takeOrdered(5, key=lambda kv: (-kv[1], kv[0]))

delivered.unpersist()
_, best, all_t = bench(full_run, repeat=3)
print(f"\nTemps pipeline RDD complet (3 exécutions) : {all_t}  -> meilleur {best:.2f} s")
record_timing("part2_rdd_analysis_best_s", best)
record_timing("part2_rdd_analysis_all_s", all_t)

save_result("part2_rdd", {"delivered_raw": n_raw, "delivered_unique": n_unique, "by_city": table,
                          "top5": top5, "stages": stats, "ca_brut": ca_brut})
hold_ui()
spark.stop()
