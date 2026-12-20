"""Partie 1 - SparkSession connectée au cluster standalone et informations du déploiement."""
import socket

from common import SPARK_MASTER, banner, get_spark, hold_ui

spark = get_spark("FastFood-Part1-Cluster")
sc = spark.sparkContext

banner("PARTIE 1 - Informations sur la session")
print(f"Version de Spark       : {spark.version}")
print(f"Master                 : {sc.master}   (demandé : {SPARK_MASTER})")
print(f"appName                : {sc.appName}")
print(f"defaultParallelism     : {sc.defaultParallelism}  (cœurs disponibles pour l'application)")
print(f"Driver                 : {socket.gethostname()}")
print(f"Application id         : {sc.applicationId}")
print(f"Spark UI (driver)      : {sc.uiWebUrl}")

# Où s'exécutent réellement les tâches ? Chaque tâche renvoie le nom de son executor/worker.
banner("Répartition de 16 partitions sur les executors")
def where(_):
    import os, socket as s
    yield s.gethostname()

hosts = sc.parallelize(range(16), 16).mapPartitions(where).countByValue()
for h, n in sorted(hosts.items()):
    print(f"  {h:<20} {n} tâches")
print("\nAttendu : l'UI du Master (http://localhost:8080) liste 2 Workers 'ALIVE'.")
hold_ui()
spark.stop()
