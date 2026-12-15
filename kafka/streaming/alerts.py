"""Les 4 requêtes d'alertes : détection -> analytics.alerts (ON CONFLICT DO NOTHING) -> topic Kafka "alerts".

| requête          | source           | fenêtre                                | alerte(s)
| scalping         | order_created    | glissante 2 min / 30 s, par client     | SCALPING_SUSPECTED
| payment_failures | payments.events  | tumbling 1 min                         | PAYMENT_FAILURE_SPIKE
| inventory        | inventory.events | glissante 1 min / 30 s, par entité     | CONCERT_NEARLY_SOLD_OUT, MERCH_LOW_STOCK,
|                  |                  |                                        | WAREHOUSE_SATURATION
| abandoned_cart   | clickstream      | session (ABANDONED_CART_GAP), append   | ABANDONED_CART

FENÊTRES GLISSANTES ET « DOUBLES » ALERTES (comportement accepté) :
une fenêtre de 1 min qui avance de 30 s fait que chaque instant appartient à 2 fenêtres. Un concert qui
dépasse 90 % à 20:00:40 est vu dans [20:00:00, 20:01:00[ ET dans [20:00:30, 20:01:30[ : on obtient
2 alertes, avec 2 window_start donc 2 alert_id différents. Ce n'est pas un doublon (la requête de contrôle
GROUP BY alert_type, entity_key, window_start n'en trouve aucun) : c'est le même constat fait sur 2 fenêtres
qui se chevauchent. Le prix d'une détection plus réactive qu'avec des fenêtres fixes.

MODE UPDATE : une fenêtre déjà en alerte est réémise à chaque nouvel événement (5, 6, 7 commandes...).
Même alert_id -> ON CONFLICT DO NOTHING l'ignore : metric_value garde la valeur AU FRANCHISSEMENT du seuil.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import common


# =====================================================================  logique pure (testée sans Kafka)
def build_scalping(orders: DataFrame) -> DataFrame:
    """Un même client qui passe plus de SCALPING_MAX_ORDERS commandes en 2 minutes : bot de revente probable."""
    created = (orders.where(F.col("event_type") == "order_created")
               .withWatermark("event_time", common.WATERMARK_DELAY))
    agg = (created.groupBy(F.window("event_time", "2 minutes", "30 seconds"),
                           F.col("payload.customer_id").alias("customer_id"))
           .agg(F.count(F.lit(1)).alias("orders"), F.sum("payload.ticket_qty").alias("tickets")))
    flagged = agg.where(F.col("orders") > common.SCALPING_MAX_ORDERS)
    return common.alert_columns(
        flagged, F.lit("SCALPING_SUSPECTED"), F.col("customer_id"), F.lit("warning"), F.col("orders"),
        F.format_string("Client %s : %d commandes et %d billets en 2 min (seuil %d)",
                        F.col("customer_id"), F.col("orders"), F.col("tickets"), F.lit(common.SCALPING_MAX_ORDERS)))


def build_payment_failures(payments: DataFrame) -> DataFrame:
    """Plus de PAYMENT_FAILURE_RATE de refus sur une minute, avec au moins PAYMENT_MIN_COUNT paiements."""
    p = payments.withWatermark("event_time", common.WATERMARK_DELAY)
    agg = (p.groupBy(F.window("event_time", "1 minute"))
           .agg(F.count(F.lit(1)).alias("total"),
                F.sum(F.when(F.col("payload.status") == "REFUSED", 1).otherwise(0)).alias("refused")))
    rate = F.col("refused") / F.col("total")
    flagged = agg.where((F.col("total") >= common.PAYMENT_MIN_COUNT) & (rate > common.PAYMENT_FAILURE_RATE))
    return common.alert_columns(
        flagged, F.lit("PAYMENT_FAILURE_SPIKE"), F.lit("payments"), F.lit("critical"), rate,
        F.format_string("%.0f %% de paiements refusés en 1 min (%d sur %d)",
                        rate * 100, F.col("refused"), F.col("total")))


def build_inventory(inventory: DataFrame) -> DataFrame:
    """Concert quasi complet, stock de merch bas, entrepôt saturé : une seule requête, un seul état.

    Chaque événement devient 1 (concert) ou 2 (merch : le sku ET son entrepôt) « candidats ».
    Sur la fenêtre on garde le PIC de remplissage et le CREUX de stock : une annulation qui fait
    redescendre la jauge n'efface pas le constat.
    """
    p = F.col("payload")
    is_concert, is_merch = p["kind"] == "concert", p["kind"] == "merch"
    null_long = F.lit(None).cast("long")

    def candidate(alert_type: str, key, level, available, threshold):
        return F.struct(F.lit(alert_type).alias("alert_type"), key.alias("entity_key"),
                        level.cast("double").alias("level"), available.alias("available"),
                        threshold.alias("threshold"))

    candidates = F.array(
        F.when(is_concert, candidate("CONCERT_NEARLY_SOLD_OUT", p["product_id"], p["fill_rate"], null_long, null_long)),
        F.when(is_merch, candidate("MERCH_LOW_STOCK", p["sku"], F.lit(None), p["sku_available"], p["low_stock_threshold"])),
        F.when(is_merch, candidate("WAREHOUSE_SATURATION", p["warehouse_id"], p["fill_rate"], null_long, null_long)),
    )
    exploded = (inventory.withWatermark("event_time", common.WATERMARK_DELAY)
                .select("event_time", F.explode(candidates).alias("c"))
                .where(F.col("c").isNotNull() & F.col("c.entity_key").isNotNull())
                .select("event_time", "c.*"))
    agg = (exploded.groupBy(F.window("event_time", "1 minute", "30 seconds"), "alert_type", "entity_key")
           .agg(F.max("level").alias("max_level"), F.min("available").alias("min_available"),
                F.max("threshold").alias("threshold")))

    t = F.col("alert_type")
    fill_types = t.isin("CONCERT_NEARLY_SOLD_OUT", "WAREHOUSE_SATURATION")
    flagged = agg.where((fill_types & (F.col("max_level") >= common.FILL_RATE_ALERT_THRESHOLD))
                        | ((t == "MERCH_LOW_STOCK") & (F.col("min_available") <= F.col("threshold"))))
    severity = (F.when((t == "CONCERT_NEARLY_SOLD_OUT") & (F.col("max_level") >= 0.98), "critical")
                .otherwise("warning"))
    metric = F.when(t == "MERCH_LOW_STOCK", F.col("min_available")).otherwise(F.col("max_level"))
    message = (F.when(t == "CONCERT_NEARLY_SOLD_OUT",
                      F.format_string("Concert %s rempli à %.0f %%", F.col("entity_key"), F.col("max_level") * 100))
               .when(t == "WAREHOUSE_SATURATION",
                     F.format_string("Entrepôt %s rempli à %.0f %%", F.col("entity_key"), F.col("max_level") * 100))
               .otherwise(F.format_string("Stock bas sur %s : %d restants (seuil %d)",
                                          F.col("entity_key"), F.col("min_available"), F.col("threshold"))))
    return common.alert_columns(flagged, t, F.col("entity_key"), severity, metric, message)


def build_abandoned_cart(clicks: DataFrame) -> DataFrame:
    """Session fermée (ABANDONED_CART_GAP sans activité) avec un ajout au panier mais sans passage en caisse.

    Mode append : la session n'est émise qu'UNE fois, quand le watermark dépasse sa fin. Une session avec
    checkout_started mais sans purchase (paiement refusé, rupture) n'est pas un abandon : c'est un échec.
    """
    c = clicks.withWatermark("event_time", common.WATERMARK_DELAY)
    etype = F.col("event_type")
    is_add = etype == "add_to_cart"
    sessions = (c.groupBy(F.session_window("event_time", common.ABANDONED_CART_GAP),
                          F.col("payload.session_id").alias("session_id"))
                .agg(F.max("payload.customer_id").alias("customer_id"),
                     F.sum(F.when(is_add, F.col("payload.quantity")).otherwise(0)).alias("items"),
                     F.sum(F.when(is_add, F.col("payload.quantity") * F.col("payload.price_cents")).otherwise(0))
                      .alias("cart_cents"),
                     F.sum(F.when(etype == "checkout_started", 1).otherwise(0)).alias("checkouts")))
    abandoned = sessions.where((F.col("items") > 0) & (F.col("checkouts") == 0))
    return common.alert_columns(
        abandoned, F.lit("ABANDONED_CART"), F.col("session_id"), F.lit("info"), F.col("cart_cents"),
        F.format_string("Panier abandonné : %d article(s), %.2f EUR (client %s)",
                        F.col("items"), F.col("cart_cents") / 100, F.coalesce(F.col("customer_id"), F.lit("anonyme"))),
        window_col="session_window")


# =====================================================================  branchement sur Kafka
def start(spark: SparkSession) -> list:
    """Démarre les 4 requêtes ; chacune a son checkpoint s3a://checkpoints/streaming/<nom>."""
    def topic(name: str) -> DataFrame:
        return common.parse_events(common.read_topic(spark, name), common.PAYLOAD_SCHEMAS[name])

    trig = common.ALERT_TRIGGER
    return [
        common.start_query(build_scalping(topic("orders.events")), "scalping", trig, "update", common.insert_alerts),
        common.start_query(build_payment_failures(topic("payments.events")), "payment_failures", trig, "update",
                           common.insert_alerts),
        common.start_query(build_inventory(topic("inventory.events")), "inventory", trig, "update",
                           common.insert_alerts),
        common.start_query(build_abandoned_cart(topic("clickstream")), "abandoned_cart", trig, "append",
                           common.insert_alerts),
    ]
