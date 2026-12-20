"""graph_lib.py - construction du graphe (sans dépendance à GraphFrames, donc testable seule)."""
from pyspark.sql import functions as F


def build_vertices_edges(silver):
    """À partir de la couche Silver (commandes DELIVERED uniquement).

    Sommets : id | type ('client' | 'restaurant') | name | city | category
    Arêtes  : src (client) -> dst (restaurant) | n_orders | total_amount
    Les restaurants absents du référentiel (catégorie 'inconnu') sont gardés comme sommets :
    sinon leurs arêtes seraient orphelines (dst sans sommet correspondant).
    """
    d = silver.filter(F.col("status") == "DELIVERED")

    clients = (d.groupBy("customer_id").agg(F.first("city").alias("city"))
                .select(F.col("customer_id").alias("id"), F.lit("client").alias("type"),
                        F.lit(None).cast("string").alias("name"), "city",
                        F.lit(None).cast("string").alias("category")))

    restos = (d.groupBy("restaurant_id")
               .agg(F.first("restaurant_name", ignorenulls=True).alias("name"),
                    F.first("city").alias("city"), F.first("category").alias("category"))
               .select(F.col("restaurant_id").alias("id"), F.lit("restaurant").alias("type"),
                       "name", "city", "category"))

    vertices = clients.unionByName(restos)
    edges = (d.groupBy(F.col("customer_id").alias("src"), F.col("restaurant_id").alias("dst"))
              .agg(F.count("*").alias("n_orders"), F.round(F.sum("amount_mad"), 2).alias("total_amount")))
    return vertices, edges


def pagerank_closed_form(edges, reset_prob=0.15):
    """PageRank statique (GraphX) sur un graphe biparti client -> restaurant.

    Les clients n'ont aucune arête entrante : leur rang reste égal à reset_prob. Les restaurants
    (sans arête sortante) valent donc, dès la 1re itération :
        PR(r) = reset_prob + (1 - reset_prob) * sum_{c -> r} reset_prob / outDegree(c)
    Sert de contrôle indépendant du résultat de GraphFrames.
    """
    out_deg = edges.groupBy("src").agg(F.count("*").alias("out_deg"))
    return (edges.join(out_deg, "src")
                 .groupBy("dst")
                 .agg((F.lit(reset_prob) + (1 - reset_prob) * F.sum(F.lit(reset_prob) / F.col("out_deg")))
                      .alias("pagerank_check"))
                 .withColumnRenamed("dst", "id"))


def co_visit_support(pairs):
    """pairs(client, a, b) -> support symétrique : nombre de clients ayant visité a ET b."""
    s = pairs.groupBy("a", "b").agg(F.countDistinct("client").alias("n_clients"))
    return s.unionByName(s.select(F.col("b").alias("a"), F.col("a").alias("b"), "n_clients"))


def recommend(client_id, edges, support, restaurants_v, top=3):
    """Restaurants de même catégorie fréquentés par des clients aux goûts proches, et non encore
    visités par client_id. Score = somme des supports de co-visite avec ses restaurants habituels."""
    visited = edges.filter(F.col("src") == client_id).select(F.col("dst").alias("a"))
    cand = (support.join(visited, "a")
                   .join(visited.select(F.col("a").alias("b"), F.lit(1).alias("seen")), "b", "left")
                   .filter(F.col("seen").isNull())
                   .groupBy("b").agg(F.sum("n_clients").alias("score"))
                   .orderBy(F.desc("score"), "b").limit(top))
    return (cand.join(restaurants_v.select(F.col("id").alias("b"), "name", "city", "category"), "b")
                .orderBy(F.desc("score"), "b")
                .select(F.col("b").alias("restaurant_id"), "name", "city", "category", "score"))
