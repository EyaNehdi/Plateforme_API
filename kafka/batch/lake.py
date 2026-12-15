"""Configuration et entrées/sorties du batch lakehouse (Spark seul, sans orchestrateur).

Même découpage que le streaming : lecture / logique pure (staging.py, quality.py, consumption.py,
testée sans MinIO ni bases) / écriture (ce fichier).

Aucun secret ici : tout vient de l'environnement (compose <- .env).
  - S3A (MinIO)     : AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY, compte spark_lakehouse
  - sources         : LAKEHOUSE_READER_PASSWORD (PostgreSQL et MongoDB, lecture seule)
  - analytics       : PGHOST/PGUSER/PGPASSWORD/PGDATABASE (analytics_writer)
  - pseudonymisation: PSEUDONYMISATION_KEY
"""
from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("batch")

LAKE = os.getenv("LAKEHOUSE_ROOT", "s3a://lakehouse")
RAW_EVENTS_PATH = os.getenv("RAW_EVENTS_PATH", f"{LAKE}/raw/events")   # écrit par le streaming (bronze_events)

PG_HOST = os.getenv("PGHOST", "postgres")
PG_PORT = os.getenv("PGPORT", "5432")
PG_DB = os.getenv("PGDATABASE", "market")
MONGO_URL = os.getenv("MONGO_HOST", "mongo:27017")
SOURCE_USER = "lakehouse_reader"

LOCAL_TZ = "Europe/Paris"       # une "journée de vente" est une journée à Paris
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


def path(zone: str, name: str) -> str:
    return f"{LAKE}/{zone}/{name}"


def get_spark(app_name: str) -> SparkSession:
    """Session Spark. Delta, S3A et UTC viennent de spark-defaults.conf (même image que le streaming)."""
    builder = SparkSession.builder.appName(app_name)
    if os.getenv("SPARK_CORES_MAX"):          # le streaming garde ses 2 cœurs sur le worker
        builder = builder.config("spark.cores.max", os.environ["SPARK_CORES_MAX"])
    return builder.getOrCreate()


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("batch-%Y%m%dT%H%M%SZ")


# =====================================================================  lecture des sources
def read_postgres_table(spark: SparkSession, table: str) -> DataFrame:
    """Copie complète d'une table de service, en lecture seule (rôle lakehouse_reader)."""
    return (spark.read.format("jdbc")
            .option("url", f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}")
            .option("dbtable", table)
            .option("user", SOURCE_USER)
            .option("password", os.environ["LAKEHOUSE_READER_PASSWORD"])
            .option("driver", "org.postgresql.Driver")
            .option("fetchsize", "1000")
            .load())


def read_mongo_documents(collection: str) -> list[str]:
    """Documents d'une collection MongoDB, chacun en JSON brut (la zone raw garde le semi-structuré)."""
    from bson import json_util          # fourni par pymongo
    from pymongo import MongoClient

    url = (f"mongodb://{SOURCE_USER}:{os.environ['LAKEHOUSE_READER_PASSWORD']}@{MONGO_URL}/market"
           "?authSource=market")
    with MongoClient(url, serverSelectionTimeoutMS=10000) as client:
        docs = client["market"][collection].find({}).sort("product_id", 1)
        # relaxed JSON : ObjectId -> {"$oid": ...}, dates -> {"$date": "ISO"}
        return [json_util.dumps(d, json_options=json_util.RELAXED_JSON_OPTIONS) for d in docs]


# =====================================================================  écriture Delta
def write_raw(df: DataFrame, location: str, ingest_date: str) -> None:
    """Zone raw : une partition par jour d'ingestion. Rejouer le même jour remplace SA partition
    (replaceWhere), les autres jours restent : la raw garde l'historique des copies."""
    (df.write.format("delta")
       .mode("overwrite")
       .partitionBy("ingest_date")
       .option("replaceWhere", f"ingest_date = '{ingest_date}'")
       .save(location))


def write_table(df: DataFrame, location: str) -> None:
    """Zones staging, curated, consumption : la table est recalculée en entier à chaque exécution.
    Delta garde les versions précédentes (time travel, RESTORE)."""
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .save(location))


# =====================================================================  PostgreSQL analytics
def pg_connect():
    import psycopg2  # import ici : les tests de logique n'en ont pas besoin
    return psycopg2.connect(application_name="spark-batch", connect_timeout=10, options="-c timezone=UTC")


def upsert(table: str, rows: list[dict], key_columns: list[str], touch_updated_at: bool = False) -> int:
    """INSERT ... ON CONFLICT DO UPDATE : rejouer le batch remplace les lignes, n'en ajoute pas."""
    if not rows:
        return 0
    from psycopg2.extras import execute_values

    columns = list(rows[0].keys())
    updates = [c for c in columns if c not in key_columns]
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in updates)
    if touch_updated_at:
        set_clause += ", updated_at = now()"
    sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s "
           f"ON CONFLICT ({', '.join(key_columns)}) DO UPDATE SET {set_clause}")
    with pg_connect() as conn, conn.cursor() as cur:
        execute_values(cur, sql, [tuple(r[c] for c in columns) for r in rows], page_size=500)
    return len(rows)


def replace_rows(table: str, rows: list[dict], where: str, params: tuple) -> int:
    """Remplace d'un coup les lignes d'un périmètre (ex. un run_id) : DELETE puis INSERT, une transaction."""
    from psycopg2.extras import execute_values

    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(f"DELETE FROM {table} WHERE {where}", params)
        if rows:
            columns = list(rows[0].keys())
            execute_values(cur, f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s",
                           [tuple(r[c] for c in columns) for r in rows])
    return len(rows)


@contextmanager
def step(run_id: str, name: str):
    """Journal d'une étape dans analytics.batch_runs : 'running' au début, 'success' ou 'failed' à la fin.
    Le bloc remplit le dict reçu (rows_in, rows_out, rows_rejected, details)."""
    started = datetime.now(timezone.utc)
    info: dict = {}
    _log_step(run_id, name, "running", started, None, info)
    log.info("[%s] %s ...", run_id, name)
    try:
        yield info
    except Exception as err:
        info["details"] = f"{type(err).__name__}: {err}"[:2000]
        _log_step(run_id, name, "failed", started, datetime.now(timezone.utc), info)
        log.error("[%s] %s FAILED: %s", run_id, name, info["details"])
        raise
    _log_step(run_id, name, "success", started, datetime.now(timezone.utc), info)
    log.info("[%s] %s OK %s", run_id, name, {k: v for k, v in info.items() if k != "details"})


def _log_step(run_id, name, status, started, finished, info) -> None:
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO analytics.batch_runs
                 (run_id, step, status, started_at, finished_at, rows_in, rows_out, rows_rejected, details)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (run_id, step) DO UPDATE SET
                 status = EXCLUDED.status, started_at = EXCLUDED.started_at, finished_at = EXCLUDED.finished_at,
                 rows_in = EXCLUDED.rows_in, rows_out = EXCLUDED.rows_out,
                 rows_rejected = EXCLUDED.rows_rejected, details = EXCLUDED.details""",
            (run_id, name, status, started, finished, info.get("rows_in"), info.get("rows_out"),
             info.get("rows_rejected"), info.get("details")))
