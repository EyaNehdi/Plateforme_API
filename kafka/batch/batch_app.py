"""Batch du lakehouse (Spark seul) : raw -> staging -> curated -> consumption -> catalogue.

    run.sh run [--date AAAA-MM-JJ]      une exécution complète (par défaut : aujourd'hui à Paris)
    run.sh maintenance                   OPTIMIZE (compactage) + VACUUM de toutes les tables Delta
    run.sh history <jeu>                 historique des versions Delta d'un jeu (ex. curated.orders)
    run.sh timetravel <jeu> <version>    compare une ancienne version avec la version actuelle
    run.sh restore <jeu> <version>       remet un jeu dans l'état d'une ancienne version

Pas d'orchestrateur (voir l'ADR) : les étapes s'enchaînent ici dans l'ordre, la première erreur arrête
l'exécution, et chaque étape est journalisée dans analytics.batch_runs. Chaque étape réécrit ses
sorties en entier (ou sa partition du jour en zone raw) : relancer une exécution ne crée pas de doublon.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import catalog
import consumption
import lake
import quality
import staging

log = logging.getLogger("batch")

# Au-delà de cette part de lignes rejetées dans un jeu qui alimente la zone consumption, on ne la publie pas
MAX_REJECT_RATE = float(os.getenv("MAX_REJECT_RATE", "0.05"))
# Jeux dont dépendent les agrégats publiés. Les autres (paiements, événements Kafka) sont contrôlés et
# leurs rejets gardés, mais ils ne bloquent pas : aucun chiffre publié n'en dépend.
BLOCKING_DATASETS = ["customers", "orders", "order_items", "products", "stock", "public_holidays", "school_holidays"]
# Jeux sans lesquels les chiffres n'ont pas de sens : vides = arrêt
REQUIRED_DATASETS = ["customers", "orders", "order_items", "products"]

POSTGRES_TABLES = {
    "raw.postgres.customers": "orders.customers",
    "raw.postgres.orders": "orders.orders",
    "raw.postgres.order_items": "orders.order_items",
    "raw.postgres.payments": "payments.payments",
    "raw.postgres.stock": "inventory.stock",
    "raw.postgres.reservations": "inventory.reservations",
}


class QualityGateError(RuntimeError):
    """Les contrôles qualité bloquent la publication des agrégats."""


def location(name: str) -> str:
    return f"{lake.LAKE}/{catalog.BY_NAME[name].relative_path}" if name in catalog.BY_NAME \
        else f"{lake.LAKE}/{name.replace('.', '/')}"


def read_delta(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.format("delta").load(location(name))


def exists(spark: SparkSession, name: str) -> bool:
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, location(name))


def pseudonymisation_key() -> bytes:
    key = os.getenv("PSEUDONYMISATION_KEY", "")
    if len(key) < 32 or key == "change-me":
        raise SystemExit("PSEUDONYMISATION_KEY absente ou trop courte (32 caractères min., voir .env)")
    return key.encode("utf-8")


# =====================================================================  1. raw
def ingest_raw(spark: SparkSession, ingest_date: str) -> dict[str, int]:
    """Copie des sources, sans rien interpréter, dans la partition ingest_date de chaque jeu raw."""
    stamp = [F.current_timestamp().alias("_ingested_at"), F.lit(ingest_date).cast("date").alias("ingest_date")]
    frames: dict[str, DataFrame] = {}
    for name, table in POSTGRES_TABLES.items():
        frames[name] = lake.read_postgres_table(spark, table)

    docs = lake.read_mongo_documents("catalog")
    frames["raw.mongo.catalog"] = spark.createDataFrame([(d,) for d in docs], "document string")

    with open(os.path.join(lake.DATA_DIR, "public_holidays.json"), encoding="utf-8") as f:
        holidays = json.load(f)
    frames["raw.external.public_holidays"] = spark.createDataFrame(sorted(holidays.items()), "date string, name string")

    with open(os.path.join(lake.DATA_DIR, "school_holidays.csv"), encoding="utf-8") as f:
        reader = csv.DictReader(f, delimiter=";")
        columns = reader.fieldnames
        rows = [tuple(r[c] for c in columns) for r in reader]
    frames["raw.external.school_holidays"] = spark.createDataFrame(rows, ", ".join(f"{c} string" for c in columns))

    counts = {}
    for name, df in frames.items():
        df = df.select("*", *stamp).cache()
        counts[name] = df.count()
        lake.write_raw(df, location(name), ingest_date)
        df.unpersist()
    return counts


# =====================================================================  2. staging
def build_staging(spark: SparkSession, ingest_date: str) -> dict[str, int]:
    key = pseudonymisation_key()

    def raw(name: str) -> DataFrame:
        return read_delta(spark, name).filter(F.col("ingest_date") == F.lit(ingest_date).cast("date"))

    if exists(spark, "raw.events"):
        events = read_delta(spark, "raw.events")
    else:   # le streaming n'a encore rien écrit
        events = spark.createDataFrame([], "topic string, value string, kafka_ts timestamp")

    tables = {
        "staging.customers": staging.build_customers(raw("raw.postgres.customers"), key),
        "staging.orders": staging.build_orders(raw("raw.postgres.orders")),
        "staging.order_items": staging.build_order_items(raw("raw.postgres.order_items")),
        "staging.payments": staging.build_payments(raw("raw.postgres.payments")),
        "staging.stock": staging.build_stock(raw("raw.postgres.stock"), raw("raw.postgres.reservations")),
        "staging.products": staging.build_products(raw("raw.mongo.catalog")),
        "staging.order_events": staging.build_order_events(events, key),
        "staging.public_holidays": staging.build_public_holidays(raw("raw.external.public_holidays")),
        "staging.school_holidays": staging.build_school_holidays(raw("raw.external.school_holidays")),
    }
    counts = {}
    for name, df in tables.items():
        lake.write_table(df, location(name))
        counts[name] = read_delta(spark, name).count()
    return counts


# =====================================================================  3. curated
def build_curated(spark: SparkSession, run_id: str) -> tuple[dict[str, int], int, list[str]]:
    s = {n: read_delta(spark, f"staging.{n}") for n in catalog.CURATED_NAMES}
    prepared = {
        "customers": (s["customers"], quality.customers_rules()),
        "orders": (quality.prepare_orders(s["orders"], s["customers"]), quality.orders_rules()),
        "order_items": (quality.prepare_order_items(s["order_items"], s["orders"], s["products"]),
                        quality.order_items_rules()),
        "payments": (quality.prepare_payments(s["payments"], s["orders"]), quality.payments_rules()),
        "stock": (quality.prepare_stock(s["stock"], s["products"]), quality.stock_rules()),
        "products": (s["products"], quality.products_rules()),
        "order_events": (s["order_events"], quality.order_events_rules()),
        "public_holidays": (s["public_holidays"], quality.public_holidays_rules()),
        "school_holidays": (s["school_holidays"], quality.school_holidays_rules()),
    }

    report: list[dict] = []
    counts: dict[str, int] = {}
    rejected_total = 0
    blocking: list[str] = []
    for n, (df, rules) in prepared.items():
        result = quality.check(df, f"staging.{n}", rules, run_id)
        lake.write_table(result.valid, location(f"curated.{n}"))
        lake.write_table(result.rejected, location(f"curated.rejects.{n}"))
        report += result.report
        counts[f"curated.{n}"] = result.rows - result.rejected_rows
        rejected_total += result.rejected_rows
        if n in BLOCKING_DATASETS and result.reject_rate > MAX_REJECT_RATE:
            blocking.append(f"staging.{n} : {result.rejected_rows}/{result.rows} lignes rejetées "
                            f"({result.reject_rate:.1%} > {MAX_REJECT_RATE:.0%})")
        if n in REQUIRED_DATASETS:
            report.append(quality.dataset_check(run_id, f"staging.{n}", "not_empty", result.rows,
                                                0 if result.rows > 0 else 1, "jeu obligatoire non vide"))
            if result.rows == 0:
                blocking.append(f"staging.{n} est vide")

    checked, missing, details = quality.reconcile_paid_orders(read_delta(spark, "curated.orders"),
                                                                 read_delta(spark, "curated.order_events"))
    report.append(quality.dataset_check(run_id, "curated.orders", "paid_orders_match_kafka", checked, missing, details))

    report_rows = [{k: r[k] for k in ("run_id", "dataset", "check_name", "rows_checked", "rows_failed",
                                      "passed", "details")} for r in report]
    lake.replace_rows("analytics.quality_report", report_rows, "run_id = %s", (run_id,))
    return counts, rejected_total, blocking


# =====================================================================  4. consumption
def build_consumption(spark: SparkSession) -> dict[str, int]:
    c = {n: read_delta(spark, f"curated.{n}") for n in catalog.CURATED_NAMES}
    outputs = {
        "sales_by_concert": (consumption.build_sales_by_concert(c["orders"], c["order_items"], c["stock"]),
                             ["sale_date", "product_id"]),
        "merch_attach_rate": (consumption.build_merch_attach_rate(c["orders"], c["order_items"]),
                              ["sale_date", "product_id"]),
        "daily_sales": (consumption.build_daily_sales(c["orders"], c["order_items"], c["public_holidays"],
                                                      c["school_holidays"]), ["sale_date"]),
    }
    counts = {}
    for name, (df, keys) in outputs.items():
        lake.write_table(df, location(f"consumption.{name}"))
        rows = [r.asDict() for r in read_delta(spark, f"consumption.{name}").collect()]
        counts[f"consumption.{name}"] = lake.upsert(f"analytics.{name}", rows, keys, touch_updated_at=True)
    return counts


# =====================================================================  5. catalogue
def update_catalog(spark: SparkSession) -> int:
    rows = []
    for d in catalog.DATASETS:
        if not exists(spark, d.name):
            continue
        df = read_delta(spark, d.name)
        rows.append(catalog.catalog_row(d, location(d.name), df.count(), df.schema.json()))
    with lake.pg_connect() as conn, conn.cursor() as cur:
        for r in rows:
            cur.execute(
                """INSERT INTO analytics.data_catalog
                     (dataset, zone, location, format, owner, source, description, contains_pii, row_count,
                      schema_json, last_updated)
                   VALUES (%(dataset)s, %(zone)s, %(location)s, %(format)s, %(owner)s, %(source)s, %(description)s,
                           %(contains_pii)s, %(row_count)s, %(schema_json)s::jsonb, now())
                   ON CONFLICT (dataset) DO UPDATE SET
                     zone = EXCLUDED.zone, location = EXCLUDED.location, format = EXCLUDED.format,
                     owner = EXCLUDED.owner, source = EXCLUDED.source, description = EXCLUDED.description,
                     contains_pii = EXCLUDED.contains_pii, row_count = EXCLUDED.row_count,
                     schema_json = EXCLUDED.schema_json, last_updated = now()""", r)
    return len(rows)


# =====================================================================  commandes
def run(spark: SparkSession, ingest_date: str) -> int:
    run_id = lake.new_run_id()
    log.info("run %s, ingest_date %s", run_id, ingest_date)

    with lake.step(run_id, "raw") as info:
        counts = ingest_raw(spark, ingest_date)
        info.update(rows_in=sum(counts.values()), rows_out=sum(counts.values()), details=json.dumps(counts))

    with lake.step(run_id, "staging") as info:
        counts = build_staging(spark, ingest_date)
        info.update(rows_out=sum(counts.values()), details=json.dumps(counts))

    with lake.step(run_id, "curated") as info:
        counts, rejected, blocking = build_curated(spark, run_id)
        info.update(rows_out=sum(counts.values()), rows_rejected=rejected,
                    details=json.dumps({**counts, "blocking": blocking}, ensure_ascii=False))
        if blocking:
            raise QualityGateError("; ".join(blocking))

    with lake.step(run_id, "consumption") as info:
        counts = build_consumption(spark)
        info.update(rows_out=sum(counts.values()), details=json.dumps(counts))

    with lake.step(run_id, "catalog") as info:
        info["rows_out"] = update_catalog(spark)

    log.info("run %s terminé", run_id)
    return 0


def maintenance(spark: SparkSession) -> int:
    """OPTIMIZE regroupe les petits fichiers (le streaming en écrit un par micro-batch et par partition),
    VACUUM supprime les fichiers qui ne servent plus à aucune version de moins de 7 jours
    (le time travel reste possible sur 7 jours)."""
    from delta.tables import DeltaTable

    run_id = lake.new_run_id()
    with lake.step(run_id, "maintenance") as info:
        summary, before_total, after_total = {}, 0, 0
        for d in catalog.DATASETS:
            if not exists(spark, d.name):
                continue
            loc = location(d.name)
            before = spark.sql(f"DESCRIBE DETAIL delta.`{loc}`").first()["numFiles"]
            table = DeltaTable.forPath(spark, loc)
            table.optimize().executeCompaction()
            table.vacuum(168)
            after = spark.sql(f"DESCRIBE DETAIL delta.`{loc}`").first()["numFiles"]
            summary[d.name] = f"{before} -> {after}"
            before_total, after_total = before_total + before, after_total + after
        info.update(rows_in=before_total, rows_out=after_total,
                    details=json.dumps({"files_before_after": summary}))
        log.info("fichiers Delta : %s -> %s", before_total, after_total)
    return 0


def history(spark: SparkSession, name: str) -> int:
    (spark.sql(f"DESCRIBE HISTORY delta.`{location(name)}`")
     .select("version", "timestamp", "operation",
             F.col("operationMetrics.numOutputRows").alias("rows_written"))
     .orderBy(F.col("version").desc())
     .show(20, truncate=False))
    return 0


def timetravel(spark: SparkSession, name: str, version: int) -> int:
    old = spark.read.format("delta").option("versionAsOf", version).load(location(name))
    now = read_delta(spark, name)
    print(f"{name} : version {version} = {old.count()} lignes, version actuelle = {now.count()} lignes")
    print(f"lignes présentes maintenant mais pas en version {version} : {now.exceptAll(old).count()}")
    print(f"lignes présentes en version {version} mais plus maintenant : {old.exceptAll(now).count()}")
    return 0


def restore(spark: SparkSession, name: str, version: int) -> int:
    from delta.tables import DeltaTable
    DeltaTable.forPath(spark, location(name)).restoreToVersion(version)
    print(f"{name} remis à la version {version} (le RESTORE est lui-même une nouvelle version : réversible)")
    return history(spark, name)


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s batch %(message)s")
    parser = argparse.ArgumentParser(prog="run.sh")
    sub = parser.add_subparsers(dest="command", required=True)
    p_run = sub.add_parser("run")
    p_run.add_argument("--date", default=datetime.now(ZoneInfo(lake.LOCAL_TZ)).date().isoformat())
    sub.add_parser("maintenance")
    for cmd in ("history", "timetravel", "restore"):
        p = sub.add_parser(cmd)
        p.add_argument("dataset")
        if cmd != "history":
            p.add_argument("version", type=int)
    args = parser.parse_args(argv)

    spark = lake.get_spark(f"market-batch-{args.command}")
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.command == "run":
            date.fromisoformat(args.date)          # refuse une date mal écrite avant de toucher au lac
            return run(spark, args.date)
        if args.command == "maintenance":
            return maintenance(spark)
        if args.command == "history":
            return history(spark, args.dataset)
        if args.command == "timetravel":
            return timetravel(spark, args.dataset, args.version)
        return restore(spark, args.dataset, args.version)
    except QualityGateError as err:
        log.error("contrôles qualité bloquants, zone consumption non publiée : %s", err)
        return 2
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
