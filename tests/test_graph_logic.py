"""Test local (sans GraphFrames) : vérifie la construction du graphe et les calculs de référence
(degrés, PageRank statique, composantes connexes, motifs, recommandation, CA par restaurant)."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import networkx as nx
from pyspark.sql import functions as F
from common import PATH_SILVER_HISTORY, get_spark
from graph_lib import build_vertices_edges, co_visit_support, pagerank_closed_form, recommend

spark = get_spark("test-graph-logic")
silver = spark.read.parquet(PATH_SILVER_HISTORY)
V, E = build_vertices_edges(silver)
V.cache(); E.cache()
nv, ne = V.count(), E.count()
nc, nr = V.filter("type='client'").count(), V.filter("type='restaurant'").count()
print(f"sommets={nv} (clients={nc}, restaurants={nr}) arêtes={ne}")
assert nv == nc + nr
assert V.select("id").distinct().count() == nv, "ids de sommets uniques"
orph = E.join(V.select(F.col("id").alias("dst")), "dst", "left_anti").count()
assert orph == 0, "aucune arête orpheline"
print("OK sommets uniques, 0 arête orpheline")

edges = [(r.src, r.dst, r.n_orders, r.total_amount) for r in E.collect()]
G = nx.DiGraph(); G.add_weighted_edges_from([(s, d, 1) for s, d, *_ in edges])

# --- PageRank statique GraphX (joinVertices ne met à jour que les sommets qui reçoivent un message)
rank = {v: 0.15 for v in G.nodes}
for _ in range(10):
    msg = {}
    for u, v in G.edges:
        msg[v] = msg.get(v, 0) + rank[u] / G.out_degree(u)
    for v, m in msg.items():
        rank[v] = 0.15 + 0.85 * m
cf = {r["id"]: r["pagerank_check"] for r in pagerank_closed_form(E).collect()}
worst = max(abs(rank[k] - cf[k]) for k in cf)
print(f"PageRank itératif (10 it.) vs forme fermée : écart max {worst:.2e}")
assert worst < 1e-9

# --- degrés
indeg = {r["dst"]: r["c"] for r in E.groupBy("dst").agg(F.count("*").alias("c")).collect()}
assert all(G.in_degree(k) == v for k, v in indeg.items())

# --- composantes connexes
comps = sorted((len(c) for c in nx.connected_components(G.to_undirected())), reverse=True)
print(f"composantes connexes : {len(comps)} ; plus grande : {comps[0]} ; 5 suivantes : {comps[1:6]}")

# --- classement
top_pr = sorted(((rank[k], k) for k in rank if k.startswith('R-')), reverse=True)[:5]
print("top 5 PageRank :", [(k, round(v, 4)) for v, k in top_pr])
orders = {r["restaurant_id"]: r["c"] for r in silver.filter("status='DELIVERED'").groupBy("restaurant_id").agg(F.count("*").alias("c")).collect()}
top_o = sorted(orders.items(), key=lambda kv: -kv[1])[:5]
print("top 5 commandes :", [(k, v, "clients=%d" % indeg[k], "rang PR=%d" % (1 + [x[1] for x in sorted(((rank[k2], k2) for k2 in rank if k2.startswith('R-')), reverse=True)].index(k))) for k, v in top_o])

# --- motif équivalent : auto-jointure sur le client
e1, e2 = E.alias("e1"), E.alias("e2")
rv = V.filter("type='restaurant'")
pairs = (e1.join(e2, (F.col("e1.src") == F.col("e2.src")) & (F.col("e1.dst") < F.col("e2.dst")))
           .join(rv.alias("r1"), F.col("e1.dst") == F.col("r1.id")).join(rv.alias("r2"), F.col("e2.dst") == F.col("r2.id"))
           .filter((F.col("r1.category") == F.col("r2.category")) & (F.col("r1.category") != "inconnu"))
           .select(F.col("e1.src").alias("client"), F.col("e1.dst").alias("a"), F.col("e2.dst").alias("b")))
print("paires (client, resto a, resto b) même catégorie :", pairs.count())
sup = co_visit_support(pairs).cache()
best = E.groupBy("src").agg(F.count("*").alias("c")).orderBy(F.desc("c"), "src").first()
print("client le plus explorateur :", best["src"], best["c"], "restaurants")
rec = recommend(best["src"], E, sup, V)
rec.show(truncate=False)
visited = {r["dst"] for r in E.filter(F.col("src") == best["src"]).collect()}
assert not ({r["restaurant_id"] for r in rec.collect()} & visited)

# --- CA par restaurant : somme des arêtes == Silver
ca_e = {r["dst"]: r["s"] for r in E.groupBy("dst").agg(F.round(F.sum("total_amount"), 2).alias("s")).collect()}
ca_s = {r["restaurant_id"]: r["s"] for r in silver.filter("status='DELIVERED'").groupBy("restaurant_id").agg(F.round(F.sum("amount_mad"), 2).alias("s")).collect()}
assert max(abs(ca_e[k] - ca_s[k]) for k in ca_s) < 1e-6
print("OK CA par restaurant (arêtes) == CA Silver")
