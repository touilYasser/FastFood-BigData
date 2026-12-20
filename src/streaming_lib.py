"""streaming_lib.py - briques du pipeline temps réel (Parties 5 et 6).

Les transformations ne dépendent pas de la source : elles reçoivent un DataFrame de streaming
avec le schéma des commandes. Cela permet de les tester sur une source fichiers (tests/) puis de
les brancher sur Kafka en production sans les modifier.
"""
from pyspark.sql import functions as F

from common import (KAFKA_BOOTSTRAP, KAFKA_TOPIC, ORDER_SCHEMA, distance_band_expr,
                    enrich_with_restaurants, with_event_time)


# --------------------------------------------------------------------------
# Source Kafka et parsing
# --------------------------------------------------------------------------
def read_kafka(spark, starting_offsets="latest", max_offsets_per_trigger=None):
    """Lit le topic orders. startingOffsets ne s'applique qu'au PREMIER démarrage : ensuite,
    c'est le checkpoint qui fait foi (reprise à l'offset exact)."""
    r = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", KAFKA_TOPIC)
              .option("startingOffsets", starting_offsets)
              .option("failOnDataLoss", "false"))
    if max_offsets_per_trigger:
        r = r.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    return r.load()      # colonnes : key, value, topic, partition, offset, timestamp, timestampType


def parse_orders(raw):
    """value (binaire) -> colonnes typées via from_json avec le schéma explicite de la Partie 3."""
    parsed = raw.select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"),
    ).select("o.*", "kafka_partition", "kafka_offset")
    return with_event_time(parsed.filter(F.col("order_id").isNotNull()))


# --------------------------------------------------------------------------
# Nettoyage, dédoublonnage, enrichissement (Partie 6, étapes 1 et 2)
# --------------------------------------------------------------------------
def clean_stream(parsed, restaurants, watermark="10 minutes", dedup="within_watermark"):
    """
    1. watermark sur event_time ;
    2. dédoublonnage sur (order_id, status) :
         - 'within_watermark' : dropDuplicatesWithinWatermark (Spark >= 3.5) - l'état est purgé
           avec le watermark, même si le doublon porte un event_time légèrement différent ;
         - 'strict'           : dropDuplicates(["order_id","status"]) - littéral de l'énoncé, mais
           l'état grossit sans limite faute de colonne d'event-time dans la clé ;
         - 'with_event_time'  : dropDuplicates(["order_id","status","event_time"]) - état borné ;
    3. jointure stream-static (broadcast) avec le référentiel + colonne distance_band.
    """
    s = parsed.withWatermark("event_time", watermark)
    if dedup == "within_watermark":
        s = s.dropDuplicatesWithinWatermark(["order_id", "status"])
    elif dedup == "with_event_time":
        s = s.dropDuplicates(["order_id", "status", "event_time"])
    elif dedup == "strict":
        s = s.dropDuplicates(["order_id", "status"])
    else:
        raise ValueError(f"mode de dédoublonnage inconnu : {dedup}")
    s = enrich_with_restaurants(s, restaurants)
    return (s.withColumn("distance_band", distance_band_expr("distance_km"))
             .withColumn("event_date", F.to_date("event_time")))


# --------------------------------------------------------------------------
# Fenêtrage (Partie 6, étape 4)
# --------------------------------------------------------------------------
def _count_if(status):
    return F.sum(F.when(F.col("status") == status, 1).otherwise(0))


def kpi_tumbling_10min(clean):
    """Fenêtre tumbling de 10 min par ville : commandes créées, livrées, annulées et CA livré."""
    w = clean.groupBy(F.window("event_time", "10 minutes").alias("w"), "city").agg(
        _count_if("CREATED").alias("nb_commandes"),
        _count_if("DELIVERED").alias("nb_livrees"),
        _count_if("CANCELLED").alias("nb_annulees"),
        F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))), 2).alias("ca_mad"))
    return w.select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "nb_commandes", "nb_livrees", "nb_annulees", F.coalesce("ca_mad", F.lit(0.0)).alias("ca_mad"))


def cancel_rate_sliding(clean):
    """Fenêtre glissante (10 min, pas de 5 min) : taux d'annulation = annulations / créations."""
    w = clean.groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city").agg(
        _count_if("CREATED").alias("nb_commandes"), _count_if("CANCELLED").alias("nb_annulees"))
    return w.select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "city",
                    "nb_commandes", "nb_annulees",
                    F.round(F.col("nb_annulees") / F.when(F.col("nb_commandes") > 0, F.col("nb_commandes")), 4)
                     .alias("taux_annulation"))


def courier_sessions(clean):
    """Fenêtre de session (inactivité de 5 min) par livreur : durée de la session de travail."""
    s = (clean.filter(F.col("courier_id").isNotNull())
              .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id")
              .agg(F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"),
                   F.count("*").alias("nb_evenements")))
    return s.select("courier_id", F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
                    "first_event", "last_event",
                    F.round((F.unix_timestamp("last_event") - F.unix_timestamp("first_event")) / 60, 2)
                     .alias("duree_active_min"), "nb_evenements")


# --------------------------------------------------------------------------
# Suivi des offsets dans Kafka (monitoring, hors garantie de traitement)
# --------------------------------------------------------------------------
def make_offset_listener(group_id="spark-fastfood-monitor"):
    """StreamingQueryListener qui recopie l'endOffset de chaque micro-batch dans un consumer group
    Kafka. Spark ne commit JAMAIS ses offsets dans Kafka (la vérité est dans le checkpoint) : ce
    commit sert uniquement à rendre le retard visible avec kafka-consumer-groups.sh --describe."""
    from pyspark.sql.streaming import StreamingQueryListener

    class OffsetMonitor(StreamingQueryListener):
        def __init__(self):
            self.consumer = None

        def _consumer(self):
            if self.consumer is None:
                from kafka import KafkaConsumer
                self.consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP.split(","), group_id=group_id,
                                              enable_auto_commit=False)
            return self.consumer

        def onQueryStarted(self, event):
            pass

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            pass

        def onQueryProgress(self, event):
            try:
                from kafka import TopicPartition
                from kafka.structs import OffsetAndMetadata
                for src in event.progress.sources:
                    if "KafkaV2" not in (src.description or "") and "Kafka" not in (src.description or ""):
                        continue
                    import json as _json
                    end = _json.loads(src.endOffset) if isinstance(src.endOffset, str) else src.endOffset
                    offs = {}
                    for topic, parts in end.items():
                        for p, o in parts.items():
                            try:
                                offs[TopicPartition(topic, int(p))] = OffsetAndMetadata(int(o), "")
                            except TypeError:                       # kafka-python >= 2.1 : leader_epoch
                                offs[TopicPartition(topic, int(p))] = OffsetAndMetadata(int(o), "", -1)
                    if offs:
                        self._consumer().commit(offsets=offs)
            except Exception as exc:                                  # le monitoring ne doit jamais casser le flux
                print(f"[offset-monitor] commit ignoré : {exc}")

    return OffsetMonitor()
