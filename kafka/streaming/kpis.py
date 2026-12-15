"""Requête kpi_minute : chiffres de vente par minute, calculés sur orders.events.

    orders.events --(order_created / order_paid / order_payment_failed, watermark 2 min,
                     dédoublonnage event_id)--> fenêtre tumbling 1 min
        --(mode update, trigger 30 s)--> upsert analytics.kpi_minute ON CONFLICT (window_start)

Commandes créées et paiements refusés sont comptés à part ; le chiffre d'affaires, les billets et le merch
ne comptent que les commandes payées. L'API du tableau de bord fait la somme du jour.

Mode update : chaque micro-batch renvoie le total À JOUR des minutes qui ont changé. L'upsert REMPLACE
la ligne (il n'additionne pas) : rejouer un micro-batch après une panne réécrit les mêmes valeurs.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import common

QUERY_NAME = "kpi_minute"
COUNTED_EVENTS = ["order_created", "order_paid", "order_payment_failed"]


def build_kpi_minute(orders: DataFrame) -> DataFrame:
    """Logique pure : événements de orders.events (parsés) -> une ligne par minute."""
    events = (orders.where(F.col("event_type").isin(COUNTED_EVENTS))
              .withWatermark("event_time", common.WATERMARK_DELAY))
    # Un événement publié deux fois EN AMONT (relais outbox rejoué) ne compte qu'une fois.
    # En streaming, l'état du dédoublonnage est purgé avec le watermark ; cette variante n'existe pas en batch
    # (tests, rejeu Airflow), où dropDuplicates a le même effet sur un ensemble fini.
    events = (events.dropDuplicatesWithinWatermark(["event_id"]) if events.isStreaming
              else events.dropDuplicates(["event_id"]))
    etype = F.col("event_type")
    is_paid = etype == "order_paid"

    def paid_sum(col):
        return F.sum(F.when(is_paid, col).otherwise(0))

    def count_of(event_type):
        return F.sum(F.when(etype == event_type, 1).otherwise(0))

    merch_qty = F.col("payload.merch_qty")
    agg = (events.groupBy(F.window("event_time", "1 minute"))
           .agg(count_of("order_created").alias("orders_created"),
                count_of("order_paid").alias("orders_paid"),
                count_of("order_payment_failed").alias("payments_failed"),
                paid_sum(F.col("payload.total_cents")).alias("revenue_cents"),
                paid_sum(F.col("payload.ticket_qty")).alias("tickets_sold"),
                paid_sum(merch_qty).alias("merch_units"),
                F.sum(F.when(is_paid & (merch_qty > 0), 1).otherwise(0)).alias("orders_with_merch")))
    return agg.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("orders_created").cast("int").alias("orders_created"),
        F.col("orders_paid").cast("int").alias("orders_paid"),
        F.col("payments_failed").cast("int").alias("payments_failed"),
        F.col("revenue_cents").cast("long").alias("revenue_cents"),
        F.col("tickets_sold").cast("int").alias("tickets_sold"),
        F.col("merch_units").cast("int").alias("merch_units"),
        F.col("orders_with_merch").cast("int").alias("orders_with_merch"),
        # pas de commande payée dans la minute : pas de panier moyen (NULL), plutôt qu'une division par zéro
        F.when(F.col("orders_paid") > 0, F.floor(F.col("revenue_cents") / F.col("orders_paid")))
         .cast("long").alias("avg_basket_cents"),
    )


def write_kpi_minute(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch : quelques lignes (une par minute modifiée) -> upsert idempotent."""
    rows = [r.asDict() for r in batch_df.collect()]
    n = common.upsert("kpi_minute", rows, key_columns=["window_start"])
    common.log.info("batch %s : %d minutes mises à jour dans kpi_minute", batch_id, n)


def start(spark: SparkSession):
    orders = common.parse_events(common.read_topic(spark, "orders.events"), common.ORDER_PAYLOAD)
    return common.start_query(build_kpi_minute(orders), QUERY_NAME, common.KPI_TRIGGER, "update", write_kpi_minute)
