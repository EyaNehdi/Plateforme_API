"""Zone staging : données des zones raw nettoyées, typées, et sans email en clair.

Logique pure : DataFrame -> DataFrame, aucune lecture ni écriture (tests/test_batch_logic.py).
Règles communes :
  - noms de colonnes explicites (id -> order_id...), statuts en MAJUSCULES comme dans le contrat Kafka ;
  - dates en UTC, plus sale_date = jour à Paris (une "journée de vente" est une journée française) ;
  - l'email devient customer_code = HMAC-SHA256(clé secrète, email normalisé). Même email -> même code,
    dans PostgreSQL comme dans les événements Kafka : on peut relier un client sans connaître son email.
    Sans la clé (PSEUDONYMISATION_KEY, dans .env), on ne peut pas retrouver l'email à partir du code.
  - les doublons d'une même clé sont retirés (Kafka livre "au moins une fois").
"""
from __future__ import annotations

import hashlib
import hmac

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

LOCAL_TZ = "Europe/Paris"


# =====================================================================  pseudonymisation
def pseudonymise(email: str | None, key: bytes) -> str | None:
    """HMAC-SHA256 de l'email normalisé (espaces retirés, minuscules), en hexadécimal."""
    if email is None or not email.strip():
        return None
    return hmac.new(key, email.strip().lower().encode("utf-8"), hashlib.sha256).hexdigest()


def pseudonymise_col(email: Column, key: bytes) -> Column:
    """Version colonne Spark (UDF Python : Spark SQL n'a pas de fonction HMAC)."""
    udf = F.udf(lambda value: pseudonymise(value, key), T.StringType())
    return udf(email)


def sale_date(ts: Column) -> Column:
    return F.to_date(F.from_utc_timestamp(ts, LOCAL_TZ))


def _latest(df: DataFrame, key: str, order: Column | None = None) -> DataFrame:
    """Une ligne par clé (la plus récente si un ordre est donné)."""
    if order is None:
        return df.dropDuplicates([key])
    from pyspark.sql import Window
    w = Window.partitionBy(key).orderBy(order.desc())
    return df.withColumn("_rank", F.row_number().over(w)).filter("_rank = 1").drop("_rank")


# =====================================================================  PostgreSQL (copies des services)
def build_customers(raw: DataFrame, key: bytes) -> DataFrame:
    """Le nom et l'email ne sortent pas de la zone raw : seul le code pseudonyme passe."""
    return _latest(raw.select(
        F.col("id").cast("long").alias("customer_id"),
        pseudonymise_col(F.col("email"), key).alias("customer_code"),
    ), "customer_id")


def build_orders(raw: DataFrame) -> DataFrame:
    created = F.col("created_at").cast("timestamp")
    return _latest(raw.select(
        F.col("id").cast("long").alias("order_id"),
        F.col("customer_id").cast("long").alias("customer_id"),
        F.upper(F.trim("status")).alias("status"),
        F.col("total_cents").cast("long").alias("total_cents"),
        created.alias("created_at"),
        sale_date(created).alias("sale_date"),
    ), "order_id")        # idempotency_key : technique, inutile pour l'analyse


def build_order_items(raw: DataFrame) -> DataFrame:
    quantity = F.col("quantity").cast("long")
    price = F.col("unit_price_cents").cast("long")
    return _latest(raw.select(
        F.col("id").cast("long").alias("item_id"),
        F.col("order_id").cast("long").alias("order_id"),
        F.col("product_id").cast("long").alias("product_id"),
        F.upper(F.trim("item_type")).alias("item_type"),
        quantity.alias("quantity"),
        price.alias("unit_price_cents"),
        (quantity * price).alias("line_total_cents"),
    ), "item_id")


def build_payments(raw: DataFrame) -> DataFrame:
    return _latest(raw.select(
        F.col("id").cast("long").alias("payment_id"),
        F.col("order_id").cast("long").alias("order_id"),
        F.col("amount_cents").cast("long").alias("amount_cents"),
        F.upper(F.trim("status")).alias("status"),
        F.col("reason"),
        F.col("created_at").cast("timestamp").alias("created_at"),
    ), "payment_id")


def build_stock(stock: DataFrame, reservations: DataFrame) -> DataFrame:
    """Stock par produit : disponible (table stock) + réservé + vendu (réservations).
    Pour un concert (warehouse_id vide), capacité de la salle = disponible + réservé + vendu."""
    held = (reservations
            .groupBy(F.col("product_id").cast("long").alias("product_id"))
            .agg(F.sum(F.when(F.lower("status") == "reserved", F.col("quantity")).otherwise(0)).cast("long")
                 .alias("reserved"),
                 F.sum(F.when(F.lower("status") == "confirmed", F.col("quantity")).otherwise(0)).cast("long")
                 .alias("sold")))
    base = stock.select(
        F.col("product_id").cast("long").alias("product_id"),
        F.col("warehouse_id").cast("long").alias("warehouse_id"),
        F.col("quantity").cast("long").alias("available"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
    )
    joined = base.join(held, "product_id", "left").fillna(0, ["reserved", "sold"])
    return _latest(joined.withColumn("capacity", F.col("available") + F.col("reserved") + F.col("sold")),
                   "product_id")


# =====================================================================  MongoDB (catalogue, semi-structuré)
CATALOG_SCHEMA = T.StructType([
    T.StructField("product_id", T.LongType()),
    T.StructField("name", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("price_cents", T.LongType()),
    T.StructField("status", T.StringType()),
    T.StructField("tags", T.ArrayType(T.StringType())),
    T.StructField("attributes", T.StructType([
        T.StructField("artiste", T.StringType()),
        T.StructField("salle", T.StringType()),
        T.StructField("ville", T.StringType()),
        T.StructField("date", T.StringType()),
    ])),
])


def build_products(raw: DataFrame) -> DataFrame:
    """Un document JSON par produit -> colonnes. Les attributs varient selon la catégorie
    (billet : artiste, salle, date ; textile : tailles, couleur...) : on garde ceux des concerts."""
    doc = F.from_json("document", CATALOG_SCHEMA)
    parsed = raw.select(doc.alias("d")).select("d.*")
    return _latest(parsed.select(
        "product_id",
        F.trim("name").alias("name"),
        F.trim("category").alias("category"),
        "price_cents",
        F.upper(F.trim("status")).alias("status"),
        F.coalesce("tags", F.array().cast("array<string>")).alias("tags"),
        (F.col("category") == "Billetterie").alias("is_ticket"),
        F.col("attributes.artiste").alias("artist"),
        F.col("attributes.salle").alias("venue"),
        F.col("attributes.ville").alias("city"),
        F.to_timestamp("attributes.date").alias("event_at"),
    ), "product_id")


# =====================================================================  Kafka (zone raw du streaming)
ORDER_EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("occurred_at", T.StringType()),
    T.StructField("payload", T.StructType([
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("customer_email", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("total_cents", T.LongType()),
    ])),
])


def build_order_events(raw_events: DataFrame, key: bytes) -> DataFrame:
    """Événements orders.events copiés par le streaming : email pseudonymisé, une ligne par event_id."""
    e = (raw_events.filter(F.col("topic") == "orders.events")
         .select(F.from_json(F.col("value"), ORDER_EVENT_SCHEMA).alias("e"), "kafka_ts")
         .select("e.*", "kafka_ts"))
    occurred = F.to_timestamp("occurred_at")
    return e.select(
        "event_id",
        "event_type",
        occurred.alias("occurred_at"),
        sale_date(occurred).alias("sale_date"),
        F.col("payload.order_id").cast("long").alias("order_id"),
        F.col("payload.customer_id").cast("long").alias("customer_id"),
        pseudonymise_col(F.col("payload.customer_email"), key).alias("customer_code"),
        F.col("payload.status").alias("status"),
        F.col("payload.total_cents").alias("total_cents"),
        F.col("kafka_ts"),
    ).dropDuplicates(["event_id"])


# =====================================================================  dataset externe (data.gouv)
def build_public_holidays(raw: DataFrame) -> DataFrame:
    return _latest(raw.select(
        F.to_date("date").alias("holiday_date"),
        F.trim("name").alias("holiday_name"),
    ), "holiday_date")


def build_school_holidays(raw: DataFrame) -> DataFrame:
    """Périodes de vacances par ville. Les dates de l'Éducation nationale sont des instants UTC
    (2025-10-17T22:00:00+00:00 = samedi 18 à 0 h à Paris) : on les ramène en jours à Paris.
    end_date est exclue (jour de reprise des cours). Les lignes "Enseignants" sont écartées."""
    start = sale_date(F.to_timestamp("start_date"))
    end = sale_date(F.to_timestamp("end_date"))
    return (raw.filter(F.col("population") != "Enseignants")
            .select(F.trim("location").alias("city"),
                    F.trim("zones").alias("zone"),
                    F.trim("description").alias("description"),
                    F.trim("annee_scolaire").alias("school_year"),
                    start.alias("start_date"),
                    # un "pont" commence et finit le même jour : il dure quand même une journée
                    F.when(end > start, end).otherwise(F.date_add(start, 1)).alias("end_date"))
            .dropDuplicates(["city", "description", "start_date"]))
