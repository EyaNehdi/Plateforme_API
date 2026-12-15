"""Briques communes de l'application Spark Structured Streaming (P3).

Découpage de chaque requête :
  1. lecture   : read_topic() + parse_events()        (Kafka -> DataFrame typé selon le contrat)
  2. logique   : fonctions build_* de kpis.py/alerts.py (DataFrame -> DataFrame, sans aucune E/S)
  3. écriture  : foreachBatch -> upsert() / insert_alerts() (PostgreSQL + topic Kafka "alerts")
La logique (2) est testée sans Kafka ni PostgreSQL (tests/test_logic.py) : ce sont les MÊMES fonctions
qui tournent sur le flux en production.

Aucun secret ici : PostgreSQL lit PGHOST/PGUSER/PGPASSWORD/PGDATABASE, S3A lit AWS_* (compose <- .env).
"""
from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

log = logging.getLogger("streaming")

# =====================================================================  configuration (variables d'environnement)
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")          # 1er démarrage : tout l'historique
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000"))  # l'historique tient dans 1 batch

CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", "s3a://checkpoints/streaming")
RAW_EVENTS_PATH = os.getenv("RAW_EVENTS_PATH", "s3a://lakehouse/raw/events")

WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "2 minutes")          # retard maximum accepté
KPI_TRIGGER = os.getenv("KPI_TRIGGER", "30 seconds")
ALERT_TRIGGER = os.getenv("ALERT_TRIGGER", "10 seconds")
BRONZE_TRIGGER = os.getenv("BRONZE_TRIGGER", "1 minute")

ABANDONED_CART_GAP = os.getenv("ABANDONED_CART_GAP", "2 minutes")
FILL_RATE_ALERT_THRESHOLD = float(os.getenv("FILL_RATE_ALERT_THRESHOLD", "0.9"))
SCALPING_MAX_ORDERS = int(os.getenv("SCALPING_MAX_ORDERS", "4"))
PAYMENT_FAILURE_RATE = float(os.getenv("PAYMENT_FAILURE_RATE", "0.2"))   # > 20 % de refus...
PAYMENT_MIN_COUNT = int(os.getenv("PAYMENT_MIN_COUNT", "10"))            # ... sur au moins 10 paiements

ALERTS_TOPIC = "alerts"


def get_spark(app_name: str) -> SparkSession:
    """Session Spark. Le reste de la configuration vient de spark-defaults.conf (Delta, S3A, UTC...)."""
    builder = SparkSession.builder.appName(app_name)
    if os.getenv("SPARK_CORES_MAX"):          # laisse des cœurs libres sur le worker (Airflow, tests)
        builder = builder.config("spark.cores.max", os.environ["SPARK_CORES_MAX"])
    return builder.getOrCreate()


# =====================================================================  schémas du contrat (contracts/events/)
# Recopiés champ par champ des JSON Schema. Toute évolution = PR relue par P1, P2 et P3.
S, L, I, D = T.StringType(), T.LongType(), T.IntegerType(), T.DoubleType()


def _struct(*fields: tuple[str, T.DataType]) -> T.StructType:
    return T.StructType([T.StructField(name, dtype, True) for name, dtype in fields])


LINE_SCHEMA = _struct(("item_type", S), ("product_id", S), ("category_code", S), ("sku", S),
                      ("quantity", L), ("unit_price_cents", L))

ORDER_PAYLOAD = _struct(("order_id", S), ("customer_id", S), ("customer_email", S), ("status", S),
                        ("total_cents", L), ("ticket_qty", L), ("merch_qty", L), ("channel", S),
                        ("failure_reason", S), ("card_fingerprint", S), ("lines", T.ArrayType(LINE_SCHEMA)))

PAYMENT_PAYLOAD = _struct(("payment_id", S), ("order_id", S), ("customer_id", S), ("amount_cents", L),
                          ("status", S), ("refusal_reason", S), ("card_fingerprint", S))

# Instantané APRÈS mouvement : Spark n'a pas besoin de relire PostgreSQL pour connaître l'état du stock
INVENTORY_PAYLOAD = _struct(("kind", S), ("product_id", S), ("category_code", S), ("venue_id", S), ("sku", S),
                            ("warehouse_id", S), ("quantity", L), ("order_id", S),
                            ("capacity", L), ("sold", L), ("reserved", L), ("fill_rate", D),
                            ("sku_available", L), ("low_stock_threshold", L),
                            ("warehouse_units", L), ("warehouse_capacity", L))

CLICK_PAYLOAD = _struct(("session_id", S), ("customer_id", S), ("page", S), ("product_id", S),
                        ("category_code", S), ("sku", S), ("quantity", L), ("price_cents", L), ("user_agent", S))

PAYLOAD_SCHEMAS = {
    "orders.events": ORDER_PAYLOAD,
    "payments.events": PAYMENT_PAYLOAD,
    "inventory.events": INVENTORY_PAYLOAD,
    "clickstream": CLICK_PAYLOAD,
}


def envelope_schema(payload: T.StructType) -> T.StructType:
    """Enveloppe commune ; occurred_at reste du texte ISO 8601, converti ensuite en event_time."""
    return _struct(("event_id", S), ("event_type", S), ("event_version", I), ("occurred_at", S),
                   ("source", S), ("key", S), ("payload", payload))


# =====================================================================  lecture
def read_topic(spark: SparkSession, topics: str | list[str]) -> DataFrame:
    """Flux Kafka brut (key, value, topic, partition, offset, timestamp)."""
    if isinstance(topics, str):
        topics = [topics]
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKERS)
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", STARTING_OFFSETS)          # ignoré après le 1er démarrage : le checkpoint décide
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
            .load())


def parse_events(kafka_df: DataFrame, payload_schema: T.StructType) -> DataFrame:
    """Décode l'enveloppe JSON. Écarte les messages illisibles (ils restent visibles dans la zone raw)."""
    parsed = kafka_df.select(
        F.from_json(F.col("value").cast("string"), envelope_schema(payload_schema)).alias("e"),
        F.col("topic"), F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
    )
    return (parsed.select("e.*", "topic", "kafka_partition", "kafka_offset", "kafka_ts")
            .withColumn("event_time", F.to_timestamp("occurred_at"))     # temps de l'événement (UTC)
            .where(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()))


# =====================================================================  format commun des alertes
ALERT_COLUMNS = ["alert_id", "alert_type", "severity", "entity_key", "window_start", "window_end",
                 "metric_value", "message"]


def alert_columns(df: DataFrame, alert_type, entity_key, severity, metric_value, message,
                  window_col: str = "window") -> DataFrame:
    """Met une détection au format de analytics.alerts.

    alert_id = md5(type|clé|début de fenêtre) : le même constat donne TOUJOURS le même identifiant,
    donc un micro-batch rejoué ou une fenêtre réémise (mode update) ne crée pas de doublon.
    """
    ws = F.col(f"{window_col}.start")
    ws_text = F.date_format(ws, "yyyy-MM-dd'T'HH:mm:ss'Z'")        # session en UTC (spark-defaults.conf)
    return df.select(
        F.md5(F.concat_ws("|", alert_type, entity_key, ws_text)).alias("alert_id"),
        alert_type.alias("alert_type"),
        severity.alias("severity"),
        entity_key.alias("entity_key"),
        ws.alias("window_start"),
        F.col(f"{window_col}.end").alias("window_end"),
        metric_value.cast("double").alias("metric_value"),
        message.alias("message"),
    )


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:                                          # Spark renvoie des datetime naïfs en UTC
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def alert_envelope(alert: dict) -> dict:
    """Enveloppe commune (contrat) d'une alerte publiée dans le topic alerts.

    event_id DÉTERMINISTE (uuid5 de alert_id) : si une panne fait republier une alerte,
    les consommateurs reconnaissent le doublon.
    """
    return {
        "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"market:alert:{alert['alert_id']}")),
        "event_type": "alert_raised",
        "event_version": 1,
        "occurred_at": _iso(alert.get("created_at") or datetime.now(timezone.utc)),
        "source": "spark-streaming",
        "key": alert["entity_key"],
        "payload": {
            "alert_id": alert["alert_id"], "alert_type": alert["alert_type"], "severity": alert["severity"],
            "entity_key": alert["entity_key"], "message": alert["message"],
            "metric_value": alert["metric_value"],
            "window_start": _iso(alert["window_start"]), "window_end": _iso(alert["window_end"]),
        },
    }


# =====================================================================  écritures PostgreSQL
def pg_connect():
    """Connexion analytics_writer : psycopg2 lit PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE."""
    import psycopg2  # import ici : les tests de logique n'en ont pas besoin
    # Les datetime venant de Spark sont "naïfs" (UTC) : la session PostgreSQL doit être en UTC pour les lire juste
    return psycopg2.connect(application_name="spark-streaming", connect_timeout=10, options="-c timezone=UTC")


def upsert(table: str, rows: list[dict], key_columns: list[str], touch_updated_at: bool = True) -> int:
    """INSERT ... ON CONFLICT (clé) DO UPDATE : rejouer le même batch donne le même état (idempotent)."""
    if not rows:
        return 0
    from psycopg2.extras import execute_values
    columns = list(rows[0])
    updates = [f"{c} = EXCLUDED.{c}" for c in columns if c not in key_columns]
    if touch_updated_at:
        updates.append("updated_at = now()")
    sql = (f"INSERT INTO analytics.{table} ({', '.join(columns)}) VALUES %s "
           f"ON CONFLICT ({', '.join(key_columns)}) DO UPDATE SET {', '.join(updates)}")
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:             # "with conn" = une transaction : tout ou rien
            execute_values(cur, sql, [tuple(r[c] for c in columns) for r in rows])
    finally:
        conn.close()
    return len(rows)


def insert_alerts(batch_df: DataFrame, batch_id: int) -> int:
    """foreachBatch des 4 requêtes d'alertes.

    Ordre : INSERT (transaction ouverte) -> publication Kafka des seules alertes nouvelles -> COMMIT.
      - panne avant le COMMIT : rollback, le micro-batch est rejoué, rien n'est perdu ni doublé en base ;
      - panne entre la publication et le COMMIT : l'alerte est republiée avec le MÊME event_id (dédoublonnable).
    L'ordre inverse (COMMIT puis publication) risquerait de PERDRE l'alerte dans Kafka : on préfère un doublon
    reconnaissable à une perte.
    """
    rows = [r.asDict() for r in batch_df.select(*ALERT_COLUMNS).collect()]   # agrégats : quelques lignes
    if not rows:
        return 0
    from psycopg2.extras import execute_values
    sql = ("INSERT INTO analytics.alerts (" + ", ".join(ALERT_COLUMNS) + ") VALUES %s "
           "ON CONFLICT DO NOTHING "
           "RETURNING alert_id, alert_type, severity, entity_key, window_start, window_end, metric_value, "
           "message, created_at")
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            new = execute_values(cur, sql, [tuple(r[c] for c in ALERT_COLUMNS) for r in rows], fetch=True)
            names = [d[0] for d in cur.description] if new else []
            fresh = [dict(zip(names, n)) for n in new]
            if fresh:
                publish_alerts(batch_df.sparkSession, fresh)
    finally:
        conn.close()
    log.info("batch %s : %d alertes détectées, %d nouvelles", batch_id, len(rows), len(fresh))
    return len(fresh)


def publish_alerts(spark: SparkSession, alerts: list[dict]) -> None:
    """Publie les alertes dans le topic Kafka "alerts" avec le JAR Kafka de Spark (pas de lib Python en plus)."""
    payload = [(a["entity_key"], json.dumps(alert_envelope(a), ensure_ascii=False)) for a in alerts]
    (spark.createDataFrame(payload, "key string, value string")
     .write.format("kafka")
     .option("kafka.bootstrap.servers", KAFKA_BROKERS)
     .option("topic", ALERTS_TOPIC)
     .save())


# =====================================================================  démarrage d'une requête
def start_query(df: DataFrame, name: str, trigger: str, output_mode: str, foreach_batch):
    """Une requête = un checkpoint à elle (offsets + état). Modifier une requête n'invalide que le sien."""
    return (df.writeStream
            .queryName(name)
            .outputMode(output_mode)
            .trigger(processingTime=trigger)
            .option("checkpointLocation", f"{CHECKPOINT_ROOT}/{name}")
            .foreachBatch(foreach_batch)
            .start())
