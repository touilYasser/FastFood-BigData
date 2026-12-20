"""Partie 4 - Analyse de graphes avec GraphFrames (clients -> restaurants).

Lancer avec le package graphframes:graphframes:0.8.3-spark3.5-s_2.12 (chargé par common.get_spark).
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import (PATH_CHECKPOINTS, PATH_SILVER_HISTORY, banner, get_spark, hold_ui, save_result)
from graph_lib import build_vertices_edges, co_visit_support, pagerank_closed_form, recommend

from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM

spark = get_spark("FastFood-Part4-Graphs", {"spark.sql.maxPlanStringLength": "4096"})
sc = spark.sparkContext
silver = spark.read.parquet(PATH_SILVER_HISTORY)

# ---- 1. Construction du graphe ---------------------------------------------------------------
vertices, edges = build_vertices_edges(silver)
vertices.cache(); edges.cache()
g = GraphFrame(vertices, edges)
banner("PARTIE 4 - Graphe clients -> restaurants (commandes DELIVERED)")
n_v, n_e = g.vertices.count(), g.edges.count()
n_c = g.vertices.filter("type = 'client'").count()
n_r = g.vertices.filter("type = 'restaurant'").count()
print(f"Sommets : {n_v}  (clients : {n_c}, restaurants : {n_r})   |   Arêtes : {n_e}")
g.vertices.show(5, truncate=False)
g.edges.show(5)

resto_v = vertices.filter("type = 'restaurant'")

# ---- 2. Degrés ---------------------------------------------------------------------------------
banner("Top 10 restaurants : clients distincts (inDegrees)")
top_in = (g.inDegrees.join(resto_v, "id")
           .select("id", "name", "city", "category", F.col("inDegree").alias("clients_distincts"))
           .orderBy(F.desc("clients_distincts"), "id").limit(10))
top_in.show(truncate=False)

banner("Top 10 clients : restaurants différents fréquentés (outDegrees)")
top_out = (g.outDegrees.join(vertices.filter("type = 'client'"), "id")
            .select("id", "city", F.col("outDegree").alias("restaurants_differents"))
            .orderBy(F.desc("restaurants_differents"), "id").limit(10))
top_out.show()

# ---- 3. PageRank ------------------------------------------------------------------------------
banner("PageRank (resetProbability=0.15, maxIter=10) - top 10 restaurants")
pr = g.pageRank(resetProbability=0.15, maxIter=10)
pr_rest = (pr.vertices.filter("type = 'restaurant'")
             .select("id", "name", "city", "category", F.round("pagerank", 4).alias("pagerank"))
             .orderBy(F.desc("pagerank"), "id"))
pr_rest.limit(10).show(truncate=False)

# Contrôle indépendant : forme fermée du PageRank statique sur graphe biparti
chk = (pr.vertices.filter("type = 'restaurant'").select("id", "pagerank")
         .join(pagerank_closed_form(g.edges), "id")
         .select(F.max(F.abs(F.col("pagerank") - F.col("pagerank_check"))).alias("ecart_max")).first()["ecart_max"])
print(f"Écart max entre GraphFrames et la formule fermée : {chk:.2e}"
      + ("  -> OK" if chk is not None and chk < 1e-6 else "  -> à commenter dans le rapport"))

banner("Comparaison PageRank vs top 5 de la Partie 2 (commandes livrées)")
orders_by_r = (silver.filter("status = 'DELIVERED'").groupBy("restaurant_id")
                     .agg(F.count("*").alias("commandes_livrees")).withColumnRenamed("restaurant_id", "id"))
ranked = (pr_rest.withColumn("rang_pagerank", F.row_number().over(
              Window.orderBy(F.desc("pagerank"), "id")))
                 .join(orders_by_r, "id").join(g.inDegrees, "id")
                 .withColumnRenamed("inDegree", "clients_distincts")
                 .withColumn("commandes_par_client", F.round(F.col("commandes_livrees") / F.col("clients_distincts"), 2)))
top5_p2 = orders_by_r.orderBy(F.desc("commandes_livrees"), "id").limit(5)
cmp = (top5_p2.join(ranked.select("id", "name", "rang_pagerank", "pagerank", "clients_distincts", "commandes_par_client"), "id")
              .orderBy(F.desc("commandes_livrees")))
cmp.show(truncate=False)
print("Lecture : le PageRank compte les CLIENTS DISTINCTS (une arête par couple, quel que soit le nombre de\n"
      "commandes) pondérés par la 'fidélité dispersée' de chaque client (1 / outDegree). Un restaurant très\n"
      "commandé par quelques clients seulement (commandes_par_client élevé) chute donc au classement.")

# ---- 4. Composantes connexes ------------------------------------------------------------------
banner("Composantes connexes")
sc.setCheckpointDir(f"{PATH_CHECKPOINTS}/graphframes_cc")
cc = g.connectedComponents(algorithm="graphx")
sizes = cc.groupBy("component").count().orderBy(F.desc("count"))
n_comp = sizes.count()
biggest = sizes.first()["count"]
print(f"Nombre de composantes : {n_comp}  |  taille de la plus grande : {biggest}  ({biggest / n_v:.1%} des sommets)")
sizes.show(5)

# ---- 5. Motifs : même client, deux restaurants différents de la même catégorie -----------------
banner('Motifs find("(c)-[e1]->(r1); (c)-[e2]->(r2)") - même catégorie')
motifs = g.find("(c)-[e1]->(r1); (c)-[e2]->(r2)")
same_cat = motifs.filter((F.col("r1.category") == F.col("r2.category"))
                         & (F.col("r1.category") != "inconnu")
                         & (F.col("r1.id") < F.col("r2.id")))        # évite les paires symétriques
same_cat.select(F.col("c.id").alias("client"), F.col("r1.name").alias("restaurant_1"),
                F.col("r2.name").alias("restaurant_2"), F.col("r1.category").alias("categorie"),
                F.col("e1.n_orders").alias("cmd_1"), F.col("e2.n_orders").alias("cmd_2")).show(10, truncate=False)
n_motifs = same_cat.count()
print(f"Motifs trouvés : {n_motifs}")

pairs = same_cat.select(F.col("c.id").alias("client"), F.col("r1.id").alias("a"), F.col("r2.id").alias("b"))
support = co_visit_support(pairs).cache()

banner("Recommandation simple pour un client")
target = top_out.first()["id"]                       # le client le plus explorateur
print(f"Client ciblé : {target}")
print("Restaurants déjà fréquentés :")
(g.edges.filter(F.col("src") == target).join(resto_v.select(F.col("id").alias("dst"), "name", "category"), "dst")
   .select("dst", "name", "category", "n_orders").orderBy(F.desc("n_orders")).show(truncate=False))
print("Restaurants proposés (même catégorie, plébiscités par des clients aux habitudes proches) :")
recommend(target, g.edges, support, vertices).show(truncate=False)

# ---- 6. aggregateMessages : CA reçu par restaurant ---------------------------------------------
banner("aggregateMessages : chiffre d'affaires total par restaurant")
agg = g.aggregateMessages(F.sum(AM.msg).alias("ca_aggregate_messages"), sendToDst=AM.edge["total_amount"])
agg.join(resto_v.select("id", "name", "city"), "id").orderBy(F.desc("ca_aggregate_messages")).show(10, truncate=False)

by_groupby = g.edges.groupBy("dst").agg(F.round(F.sum("total_amount"), 2).alias("ca_groupby")).withColumnRenamed("dst", "id")
by_silver = (silver.filter("status = 'DELIVERED'").groupBy("restaurant_id")
                   .agg(F.round(F.sum("amount_mad"), 2).alias("ca_silver")).withColumnRenamed("restaurant_id", "id"))
check = (agg.join(by_groupby, "id").join(by_silver, "id")
            .select(F.max(F.abs(F.col("ca_aggregate_messages") - F.col("ca_groupby"))).alias("ecart_groupby"),
                    F.max(F.abs(F.col("ca_aggregate_messages") - F.col("ca_silver"))).alias("ecart_silver"),
                    F.count("*").alias("restaurants")).first())
print(f"Vérification sur {check['restaurants']} restaurants : écart max vs groupBy = {check['ecart_groupby']:.4f} ; "
      f"vs Silver = {check['ecart_silver']:.4f}  (attendu : ~0)")

save_result("part4_graphs", {
    "vertices": n_v, "edges": n_e, "clients": n_c, "restaurants": n_r,
    "top10_indegree": [r.asDict() for r in top_in.collect()],
    "top10_outdegree": [r.asDict() for r in top_out.collect()],
    "top10_pagerank": [r.asDict() for r in pr_rest.limit(10).collect()],
    "pagerank_vs_part2": [r.asDict() for r in cmp.collect()],
    "connected_components": {"count": n_comp, "largest": biggest},
    "same_category_motifs": n_motifs,
    "aggregate_messages_check": check.asDict()})
hold_ui()
spark.stop()
