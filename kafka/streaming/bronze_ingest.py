"""Requête bronze_events : copie BRUTE de tous les topics (sauf dlq.events) dans la zone raw du lakehouse.

    6 topics --(aucune interprétation)--> Delta s3a://lakehouse/raw/events, partitionBy(topic, ingest_date)

- On garde la valeur JSON telle quelle : la zone raw est la source de vérité qu'Airflow retraitera
  (staging -> curated -> consumption). Un message illisible est conservé (event_id vide), pas perdu.
- ingest_date vient du timestamp KAFKA (pas de l'heure courante) : un micro-batch rejoué retombe dans
  la même partition.
- Exactly-once natif : le sink Delta inscrit l'identifiant de chaque micro-batch dans son journal
  (_delta_log). Un batch rejoué après une panne est reconnu comme déjà écrit et ignoré.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import common

QUERY_NAME = "bronze_events"
TOPICS = ["clickstream", "orders.events", "payments.events", "inventory.events", "catalog.events", "alerts"]


def build_bronze(kafka_df: DataFrame) -> DataFrame:
    """Logique pure : colonnes de la source Kafka -> lignes de la zone raw."""
    value = F.col("value").cast("string")
    return kafka_df.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("key"),
        value.alias("value"),                                             # JSON brut, intact
        F.get_json_object(value, "$.event_id").alias("event_id"),          # pour filtrer sans tout parser
        F.get_json_object(value, "$.event_type").alias("event_type"),
        F.get_json_object(value, "$.occurred_at").alias("occurred_at"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date("timestamp").alias("ingest_date"),                      # déterministe en cas de rejeu
    )


def start(spark: SparkSession):
    return (build_bronze(common.read_topic(spark, TOPICS))
            .writeStream
            .queryName(QUERY_NAME)
            .format("delta")
            .outputMode("append")
            .partitionBy("topic", "ingest_date")
            .trigger(processingTime=common.BRONZE_TRIGGER)
            .option("checkpointLocation", f"{common.CHECKPOINT_ROOT}/{QUERY_NAME}")
            .start(common.RAW_EVENTS_PATH))
