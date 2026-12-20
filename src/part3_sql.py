"""Partie 3 - Spark SQL et DataFrames : schéma explicite, SQL, jointure, UDF, Parquet, explain."""
import io
from contextlib import redirect_stdout

from pyspark.sql import functions as F

from common import (ORDER_SCHEMA, PATH_HISTORY, PATH_SILVER_HISTORY, banner, bench, distance_band_expr,
                    distance_band_udf, enrich_with_restaurants, get_spark, hold_ui, read_restaurants,
                    record_timing, save_result, with_event_time)

spark = get_spark("FastFood-Part3-SQL")

# ---- 1. Lecture avec schéma explicite (aucune inférence) -----------------------------------
orders = with_event_time(spark.read.schema(ORDER_SCHEMA).json(PATH_HISTORY))
restaurants = read_restaurants(spark)
banner("PARTIE 3 - Schémas explicites")
orders.printSchema()
restaurants.printSchema()
print("Commandes (événements) :", orders.count(), "| restaurants :", restaurants.count())

# Un seul exemplaire par (order_id, status) : élimine les ~2 % de doublons du générateur
clean = orders.dropDuplicates(["order_id", "status"])
delivered = clean.filter(F.col("status") == "DELIVERED")

# ---- 2. CA par ville : API DataFrame puis SQL ----------------------------------------------
banner("CA par ville - API DataFrame")
ca_df = (delivered.groupBy("city")
                  .agg(F.count("*").alias("orders"),
                       F.round(F.sum("amount_mad"), 2).alias("revenue_mad"),
                       F.round(F.avg("amount_mad"), 2).alias("avg_basket_mad"))
                  .orderBy(F.desc("revenue_mad")))
ca_df.show()

banner("CA par ville - SQL (createOrReplaceTempView + spark.sql)")
clean.createOrReplaceTempView("orders")
restaurants.createOrReplaceTempView("restaurants")
ca_sql = spark.sql("""
    SELECT city, COUNT(*) AS orders, ROUND(SUM(amount_mad), 2) AS revenue_mad,
           ROUND(AVG(amount_mad), 2) AS avg_basket_mad
    FROM orders WHERE status = 'DELIVERED'
    GROUP BY city ORDER BY revenue_mad DESC""")
ca_sql.show()
assert ca_df.collect() == ca_sql.collect(), "DataFrame et SQL doivent donner le même résultat"
print("OK : les résultats DataFrame et SQL sont identiques.")

# ---- 3. Jointure avec le référentiel : CA par catégorie et par ville -----------------------
joined = enrich_with_restaurants(delivered, restaurants)
banner("CA par catégorie et par ville (jointure gauche avec le référentiel)")
ca_cat = (joined.groupBy("city", "category")
                .agg(F.count("*").alias("orders"), F.round(F.sum("amount_mad"), 2).alias("revenue_mad"))
                .orderBy("city", F.desc("revenue_mad")))
ca_cat.show(60, truncate=False)
n_orphan = joined.filter(F.col("category") == "inconnu").count()
print(f"Commandes livrées vers un restaurant absent du référentiel : {n_orphan} "
      f"(conservées sous la catégorie 'inconnu' grâce à la jointure gauche).")

# ---- 4. UDF vs fonctions natives ------------------------------------------------------------
banner("distance_band : UDF Python vs when/otherwise")
sample = clean.select("distance_km").distinct().orderBy("distance_km")
sample.withColumn("udf", distance_band_udf("distance_km")) \
      .withColumn("native", distance_band_expr("distance_km")).show(8)
assert sample.filter(distance_band_udf("distance_km") != distance_band_expr("distance_km")).count() == 0

# Les 50 000 lignes sont trop peu pour mesurer : on amplifie x40 (2 M de lignes).
big = clean.crossJoin(spark.range(40).withColumnRenamed("id", "k")).select("distance_km").cache()
big.count()
_, t_udf, all_udf = bench(lambda: big.withColumn("b", distance_band_udf("distance_km")).groupBy("b").count().collect())
_, t_nat, all_nat = bench(lambda: big.withColumn("b", distance_band_expr("distance_km")).groupBy("b").count().collect())
print(f"UDF Python     : {all_udf} -> {t_udf:.2f} s")
print(f"when/otherwise : {all_nat} -> {t_nat:.2f} s   (x{t_udf / max(t_nat, 1e-9):.1f} plus rapide)")
print("Plan natif :")
big.withColumn("b", distance_band_expr("distance_km")).groupBy("b").count().explain()
print("Plan UDF (noter BatchEvalPython : sérialisation JVM <-> Python ligne à ligne) :")
big.withColumn("b", distance_band_udf("distance_km")).groupBy("b").count().explain()
big.unpersist()
record_timing("part3_udf_s", t_udf)
record_timing("part3_native_when_s", t_nat)

# ---- 5. Silver : Parquet partitionné par city ----------------------------------------------
silver = (enrich_with_restaurants(clean, restaurants)
          .withColumn("distance_band", distance_band_expr("distance_km"))
          .withColumn("event_date", F.to_date("event_time")))
silver.write.mode("overwrite").partitionBy("city").parquet(PATH_SILVER_HISTORY)
banner(f"Silver écrit dans {PATH_SILVER_HISTORY}")
back = spark.read.parquet(PATH_SILVER_HISTORY)
print("Lignes relues :", back.count(), "| partitions city :", sorted(r[0] for r in back.select("city").distinct().collect()))

# ---- 6. explain(True) sur la jointure : plan logique, optimisé, physique ------------------
banner("explain(True) - jointure commandes livrées x référentiel")
join_df = (delivered.join(restaurants.select("restaurant_id", "category"), "restaurant_id")
                    .groupBy("city", "category").agg(F.sum("amount_mad").alias("revenue_mad")))
join_df.explain(True)
plan_default = join_df._jdf.queryExecution().toString()

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
join_nobc = (delivered.join(restaurants.select("restaurant_id", "category"), "restaurant_id")
                      .groupBy("city", "category").agg(F.sum("amount_mad").alias("revenue_mad")))
banner("Même jointure avec le broadcast désactivé (autoBroadcastJoinThreshold=-1)")
join_nobc.explain()
plan_nobc = join_nobc._jdf.queryExecution().toString()
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.enabled")

from common import RESULTS_DIR
RESULTS_DIR.mkdir(parents=True, exist_ok=True)
(RESULTS_DIR / "explain_join_default.txt").write_text(plan_default, encoding="utf-8")
(RESULTS_DIR / "explain_join_no_broadcast.txt").write_text(plan_nobc, encoding="utf-8")
strategy = "BroadcastHashJoin" if "BroadcastHashJoin" in plan_default else (
    "SortMergeJoin" if "SortMergeJoin" in plan_default else "autre")
print(f"\nStratégie de jointure retenue par Catalyst : {strategy}")

# ---- 7. Benchmark DataFrame (même charge de travail que la Partie 2) -----------------------
def df_full_run():
    d = (spark.read.schema(ORDER_SCHEMA).json(PATH_HISTORY)
              .filter(F.col("status") == "DELIVERED").dropDuplicates(["order_id"]))
    a = d.groupBy("city").agg(F.sum("amount_mad"), F.count("*"), F.avg("amount_mad")).collect()
    t = (d.groupBy("restaurant_id").count().orderBy(F.desc("count"), "restaurant_id").limit(5).collect())
    return a, t

_, best, all_t = bench(df_full_run, repeat=3)
print(f"\nTemps pipeline DataFrame complet (3 exécutions) : {all_t} -> meilleur {best:.2f} s")
record_timing("part3_df_analysis_best_s", best)
record_timing("part3_df_analysis_all_s", all_t)

save_result("part3_sql", {
    "by_city": [r.asDict() for r in ca_df.collect()],
    "by_category_city": [r.asDict() for r in ca_cat.collect()],
    "orphan_delivered_orders": n_orphan, "join_strategy": strategy,
    "udf_s": t_udf, "native_s": t_nat, "df_pipeline_s": best})
hold_ui()
spark.stop()
