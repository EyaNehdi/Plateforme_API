"""Tests de la logique streaming SANS Kafka ni PostgreSQL : Spark local, DataFrames batch.

Les fonctions build_* testées ici sont exactement celles des requêtes streaming. On leur donne un DataFrame
qui a les colonnes de la source Kafka de Spark (value binaire, topic, partition, offset, timestamp).

Lancement (dans le conteneur Spark, voir README / étape E) :
    python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import hashlib
import itertools
import json
import os
import sys
import unittest
import uuid
import warnings
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402

import common  # noqa: E402

T0 = datetime(2026, 12, 13, 20, 0, 0, tzinfo=timezone.utc)   # début d'une minute "ronde"
_IDS = itertools.count(1)


def next_id() -> str:
    """Identifiant au format du contrat : clé serial d'une base, en texte."""
    return str(next(_IDS))


BOT, HUMAN = "13", "14"   # deux customer_id : un bot de revente et un client normal


def iso(dt: datetime) -> str:
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def event(event_type: str, payload: dict, at: datetime, key: str | None = None) -> dict:
    """Un événement au format du contrat (même enveloppe que mock_producer.py)."""
    return {"event_id": str(uuid.uuid4()), "event_type": event_type, "event_version": 1,
            "occurred_at": iso(at), "source": "test", "key": key or "k", "payload": payload}


class SparkTestCase(unittest.TestCase):
    spark: SparkSession

    @classmethod
    def setUpClass(cls):
        # py4j (pont Python <-> JVM) laisse des sockets ouvertes : bruit sans conséquence sous unittest
        warnings.filterwarnings("ignore", category=ResourceWarning)
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-logic")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false")
                     .config("spark.ui.showConsoleProgress", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    def kafka_rows(self, topic: str, events: list[dict | str]):
        """DataFrame aux colonnes de la source Kafka ; un str est envoyé tel quel (message illisible)."""
        rows = [(e.get("key") if isinstance(e, dict) else None, json.dumps(e) if isinstance(e, dict) else e,
                 topic, 0, i, datetime.now(timezone.utc)) for i, e in enumerate(events)]
        df = self.spark.createDataFrame(
            rows, "key string, value string, topic string, partition int, offset long, timestamp timestamp")
        return df.withColumn("key", df["key"].cast("binary")).withColumn("value", df["value"].cast("binary"))

    def parsed(self, topic: str, events: list):
        return common.parse_events(self.kafka_rows(topic, events), common.PAYLOAD_SCHEMAS[topic])

    # ---- vrai moteur de streaming : source fichier (à la place de Kafka), checkpoint, foreachBatch
    @staticmethod
    def write_events(directory: str, name: str, events: list[dict]):
        with open(os.path.join(directory, name), "w", encoding="utf-8") as f:
            f.write("\n".join(json.dumps(e) for e in events) + "\n")

    def run_stream(self, src_dir: str, checkpoint: str, topic: str, build, mode: str, sink):
        """Traite ce qui est nouveau dans src_dir puis s'arrête (= un redémarrage sur le même checkpoint)."""
        from pyspark.sql import functions as F
        kafka_like = (self.spark.readStream.format("text").load(src_dir)
                      .select(F.col("value").cast("binary").alias("value"), F.lit(topic).alias("topic"),
                              F.lit(0).alias("partition"), F.lit(0).cast("long").alias("offset"),
                              F.current_timestamp().alias("timestamp")))
        out = build(common.parse_events(kafka_like, common.PAYLOAD_SCHEMAS[topic]))
        q = (out.writeStream.outputMode(mode).option("checkpointLocation", checkpoint)
             .trigger(availableNow=True).foreachBatch(sink).start())
        q.awaitTermination()


# =====================================================================  common.py
class TestCommon(SparkTestCase):

    def test_parse_order_paid(self):
        ev = event("order_paid", {
            "order_id": "42", "customer_id": "7", "status": "PAID",
            "total_cents": 8400, "ticket_qty": 2, "merch_qty": 1, "channel": "web",
            "lines": [{"item_type": "TICKET", "product_id": "3", "category_code": "GRADINS", "sku": None,
                       "quantity": 2, "unit_price_cents": 2500},
                      {"item_type": "MERCH", "product_id": "5", "category_code": None, "sku": "5",
                       "quantity": 1, "unit_price_cents": 3400}]}, T0 + timedelta(seconds=12, milliseconds=345))
        row = self.parsed("orders.events", [ev]).collect()[0]
        self.assertEqual(row["event_type"], "order_paid")
        self.assertEqual(row["payload"]["total_cents"], 8400)
        self.assertEqual(len(row["payload"]["lines"]), 2)
        self.assertEqual(row["payload"]["lines"][1]["sku"], "5")
        # "...Z" lu en UTC : session en UTC, datetime naïf renvoyé = heure UTC
        self.assertEqual(row["event_time"], datetime(2026, 12, 13, 20, 0, 12, 345000))
        self.assertEqual((row["topic"], row["kafka_partition"], row["kafka_offset"]), ("orders.events", 0, 0))

    def test_unreadable_messages_are_dropped(self):
        good = event("page_view", {"session_id": "s-1"}, T0)
        no_id = {**event("page_view", {"session_id": "s-2"}, T0), "event_id": None}
        df = self.parsed("clickstream", [good, "{pas du json", no_id, "null"])
        self.assertEqual([r["payload"]["session_id"] for r in df.collect()], ["s-1"])

    def test_alert_id_is_deterministic(self):
        from pyspark.sql import functions as F
        df = self.spark.createDataFrame([(T0.replace(tzinfo=None), (T0 + timedelta(minutes=1)).replace(tzinfo=None))],
                                        "start timestamp, end timestamp")
        df = df.select(F.struct("start", "end").alias("window"))
        out = common.alert_columns(df, F.lit("CONCERT_NEARLY_SOLD_OUT"), F.lit("3"), F.lit("critical"),
                                   F.lit(0.95), F.lit("test")).collect()[0]
        expected = hashlib.md5(b"CONCERT_NEARLY_SOLD_OUT|3|2026-12-13T20:00:00Z").hexdigest()
        self.assertEqual(out["alert_id"], expected)

    def test_alert_envelope_matches_contract(self):
        alert = {"alert_id": "0" * 32, "alert_type": "SCALPING_SUSPECTED", "severity": "warning",
                 "entity_key": "7", "message": "m", "metric_value": 6.0,
                 "window_start": T0, "window_end": T0 + timedelta(minutes=2), "created_at": T0}
        env1, env2 = common.alert_envelope(alert), common.alert_envelope(alert)
        self.assertEqual(env1["event_id"], env2["event_id"])          # republier = même event_id
        self.assertEqual(env1["event_type"], "alert_raised")
        self.assertEqual(env1["payload"]["window_start"], "2026-12-13T20:00:00.000Z")
        self.assertEqual(set(env1), {"event_id", "event_type", "event_version", "occurred_at", "source", "key", "payload"})


# =====================================================================  kpis.py
def paid(at: datetime, total: int, tickets: int = 1, merch: int = 0) -> dict:
    return event("order_paid", {"order_id": next_id(), "customer_id": "1", "status": "PAID",
                                "total_cents": total, "ticket_qty": tickets, "merch_qty": merch, "lines": []}, at)


class TestKpi(SparkTestCase):

    def test_kpi_minute_batch(self):
        import kpis
        e1 = paid(T0 + timedelta(seconds=5), 5000, tickets=2)
        events = [e1, e1,                                                # publié deux fois en amont
                  paid(T0 + timedelta(seconds=20), 6000, tickets=1, merch=1),
                  paid(T0 + timedelta(seconds=59), 2500),
                  paid(T0 + timedelta(minutes=1, seconds=1), 4000),
                  # comptées à part, sans chiffre d'affaires
                  event("order_created", {"order_id": "8", "total_cents": 99999, "lines": []}, T0),
                  event("order_created", {"order_id": "9", "total_cents": 99999, "lines": []}, T0),
                  event("order_payment_failed", {"order_id": "9", "total_cents": 99999, "lines": []}, T0),
                  event("order_cancelled", {"order_id": "7", "total_cents": 99999, "lines": []}, T0),  # ignoré
                  # minute sans commande payée : pas de panier moyen
                  event("order_created", {"order_id": "10", "total_cents": 500, "lines": []}, T0 + timedelta(minutes=3))]
        rows = {r["window_start"]: r for r in kpis.build_kpi_minute(self.parsed("orders.events", events)).collect()}
        m0 = rows[datetime(2026, 12, 13, 20, 0)]
        self.assertEqual((m0["orders_paid"], m0["revenue_cents"], m0["tickets_sold"]), (3, 13500, 4))
        self.assertEqual((m0["merch_units"], m0["orders_with_merch"], m0["avg_basket_cents"]), (1, 1, 4500))
        self.assertEqual((m0["orders_created"], m0["payments_failed"]), (2, 1))
        self.assertEqual(m0["window_end"], datetime(2026, 12, 13, 20, 1))
        self.assertEqual(rows[datetime(2026, 12, 13, 20, 1)]["orders_paid"], 1)
        m3 = rows[datetime(2026, 12, 13, 20, 3)]
        self.assertEqual((m3["orders_created"], m3["orders_paid"], m3["revenue_cents"], m3["avg_basket_cents"]), (1, 0, 0, None))
        self.assertEqual(len(rows), 3)

    def test_kpi_minute_streaming_restart_and_watermark(self):
        """Vrai moteur streaming : 4 redémarrages sur le même checkpoint, sink = upsert simulé."""
        import tempfile
        import kpis
        table: dict = {}                                     # = analytics.kpi_minute, clé window_start

        def upsert_sink(batch_df, _batch_id):
            for r in batch_df.collect():
                table[r["window_start"]] = r["orders_paid"]   # REMPLACE (comme ON CONFLICT DO UPDATE)

        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as ckpt:
            run = lambda: self.run_stream(src, ckpt, "orders.events", kpis.build_kpi_minute, "update", upsert_sink)
            self.write_events(src, "a.json", [paid(T0 + timedelta(seconds=s), 1000) for s in (1, 2, 3)])
            run()
            self.assertEqual(table, {datetime(2026, 12, 13, 20, 0): 3})

            run()                                            # redémarrage sans nouvel événement : rien ne change
            self.assertEqual(table, {datetime(2026, 12, 13, 20, 0): 3})

            self.write_events(src, "b.json", [paid(T0 + timedelta(minutes=5), 1000)])   # watermark -> 20:03
            run()                                            # seul b.json est lu (le checkpoint a les offsets)
            self.assertEqual(table, {datetime(2026, 12, 13, 20, 0): 3, datetime(2026, 12, 13, 20, 5): 1})

            self.write_events(src, "c.json", [paid(T0 + timedelta(seconds=30), 1000)])  # 20:00:30 < watermark
            run()                                            # trop en retard : ignoré
            self.assertEqual(table[datetime(2026, 12, 13, 20, 0)], 3)


# =====================================================================  alerts.py
def created(at: datetime, customer: str) -> dict:
    return event("order_created", {"order_id": next_id(), "customer_id": customer, "status": "PENDING",
                                   "total_cents": 10000, "ticket_qty": 4, "merch_qty": 0, "lines": []}, at)


def payment(at: datetime, status: str) -> dict:
    return event("payment_refused" if status == "REFUSED" else "payment_authorized",
                 {"payment_id": next_id(), "order_id": next_id(), "amount_cents": 5000,
                  "status": status}, at)


def concert(at: datetime, pid: str, fill: float, etype: str = "seats_reserved") -> dict:
    return event(etype, {"kind": "concert", "product_id": pid, "category_code": "GRADINS", "venue_id": "halle-tony-garnier",
                         "quantity": 1, "capacity": 300, "sold": int(fill * 300), "reserved": 0,
                         "fill_rate": fill}, at, key=pid)


def merch(at: datetime, sku: str, wh: str, available: int, threshold: int, wh_fill: float) -> dict:
    return event("merch_sold", {"kind": "merch", "product_id": sku[:8], "sku": sku, "warehouse_id": wh,
                                "quantity": 1, "sku_available": available, "low_stock_threshold": threshold,
                                "warehouse_units": int(wh_fill * 5000), "warehouse_capacity": 5000,
                                "fill_rate": wh_fill}, at, key=wh)


def click(at: datetime, session: str, etype: str, **payload) -> dict:
    return event(etype, {"session_id": session, "customer_id": None, **payload}, at, key=session)


def by_type(rows) -> dict:
    out: dict = {}
    for r in rows:
        out.setdefault((r["alert_type"], r["entity_key"]), []).append(r)
    return out


class TestAlerts(SparkTestCase):

    def test_scalping(self):
        import alerts
        bot = [created(T0 + timedelta(seconds=s), BOT) for s in (10, 15, 20, 25, 30, 35)]
        human = [created(T0 + timedelta(seconds=s), HUMAN) for s in (12, 50)]
        found = by_type(alerts.build_scalping(self.parsed("orders.events", bot + human)).collect())
        self.assertEqual(set(found), {("SCALPING_SUSPECTED", BOT)})
        rows = found[("SCALPING_SUSPECTED", BOT)]
        self.assertEqual(sorted(r["window_start"] for r in rows),
                         [datetime(2026, 12, 13, 19, 59), datetime(2026, 12, 13, 19, 59, 30), datetime(2026, 12, 13, 20, 0)])
        self.assertTrue(all(r["metric_value"] == 6 and r["severity"] == "warning" for r in rows))
        self.assertEqual(len({r["alert_id"] for r in rows}), 3)

    def test_payment_failure_spike(self):
        import alerts
        m0 = [payment(T0 + timedelta(seconds=i), "REFUSED" if i < 3 else "AUTHORIZED") for i in range(10)]
        m1 = [payment(T0 + timedelta(minutes=1, seconds=i), "REFUSED" if i < 1 else "AUTHORIZED") for i in range(10)]
        m2 = [payment(T0 + timedelta(minutes=2, seconds=i), "REFUSED") for i in range(5)]   # < 10 paiements
        rows = alerts.build_payment_failures(self.parsed("payments.events", m0 + m1 + m2)).collect()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["window_start"], rows[0]["severity"]), (datetime(2026, 12, 13, 20, 0), "critical"))
        self.assertAlmostEqual(rows[0]["metric_value"], 0.3)
        self.assertIn("3 sur 10", rows[0]["message"])

    def test_inventory_nearly_sold_out_and_low_stock(self):
        import alerts
        events = [concert(T0 + timedelta(seconds=10), "3", 0.85),
                  concert(T0 + timedelta(seconds=20), "3", 0.92),
                  concert(T0 + timedelta(seconds=25), "3", 0.88, "seats_released"),   # pic conservé
                  concert(T0 + timedelta(seconds=20), "1", 0.50),
                  merch(T0 + timedelta(seconds=5), "8", "2", 30, 25, 0.42),
                  merch(T0 + timedelta(seconds=40), "8", "2", 24, 25, 0.42)]
        found = by_type(alerts.build_inventory(self.parsed("inventory.events", events)).collect())
        self.assertEqual(set(found), {("CONCERT_NEARLY_SOLD_OUT", "3"), ("MERCH_LOW_STOCK", "8")})
        sold_out = found[("CONCERT_NEARLY_SOLD_OUT", "3")]
        # fenêtres glissantes : le même constat sur 2 fenêtres qui se chevauchent (2 window_start, 2 alert_id)
        self.assertEqual(sorted(r["window_start"] for r in sold_out),
                         [datetime(2026, 12, 13, 19, 59, 30), datetime(2026, 12, 13, 20, 0)])
        self.assertTrue(all(r["metric_value"] == 0.92 and r["severity"] == "warning" for r in sold_out))
        self.assertTrue(all(r["metric_value"] == 24 for r in found[("MERCH_LOW_STOCK", "8")]))

    def test_alert_queries_are_valid_in_streaming(self):
        """Spark accepte chaque requête dans son mode de sortie (update) sur un vrai flux."""
        import tempfile
        import alerts
        cases = [("orders.events", alerts.build_scalping, [created(T0 + timedelta(seconds=s), BOT) for s in range(6)]),
                 ("payments.events", alerts.build_payment_failures,
                  [payment(T0 + timedelta(seconds=i), "REFUSED" if i < 5 else "AUTHORIZED") for i in range(10)]),
                 ("inventory.events", alerts.build_inventory, [concert(T0, "3", 0.95)])]
        for topic, build, events in cases:
            seen: list = []
            with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as ckpt:
                self.write_events(src, "a.json", events)
                self.run_stream(src, ckpt, topic, build, "update", lambda df, _id: seen.extend(df.collect()))
            self.assertTrue(seen, f"aucune alerte en streaming pour {build.__name__}")
            self.assertEqual(set(seen[0].asDict().keys()), set(common.ALERT_COLUMNS))


class TestAbandonedCart(SparkTestCase):

    def sessions(self):
        return [click(T0, "A", "page_view", page="/catalog/1"),
                click(T0 + timedelta(seconds=10), "A", "add_to_cart", product_id="1", quantity=2, price_cents=2500),
                # B : achète -> pas un abandon
                click(T0, "B", "add_to_cart", product_id="2", quantity=1, price_cents=3500),
                click(T0 + timedelta(seconds=5), "B", "checkout_started"),
                click(T0 + timedelta(seconds=8), "B", "purchase", product_id="2", quantity=1),
                # C : regarde seulement -> pas un abandon
                click(T0, "C", "page_view", page="/catalog/4")]

    def test_abandoned_cart_batch(self):
        import alerts
        rows = alerts.build_abandoned_cart(self.parsed("clickstream", self.sessions())).collect()
        self.assertEqual([(r["entity_key"], r["metric_value"]) for r in rows], [("A", 5000.0)])
        r = rows[0]
        self.assertEqual(r["window_start"], datetime(2026, 12, 13, 20, 0))
        # fin de session = dernier événement + ABANDONED_CART_GAP (2 min)
        self.assertEqual(r["window_end"], datetime(2026, 12, 13, 20, 2, 10))
        self.assertEqual(r["severity"], "info")
        self.assertIn("50.00 EUR", r["message"])

    def test_abandoned_cart_streaming_needs_watermark(self):
        """Append : la session n'est émise qu'une fois le watermark passé (il faut des événements plus récents)."""
        import tempfile
        import alerts
        seen: list = []
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as ckpt:
            run = lambda: self.run_stream(src, ckpt, "clickstream", alerts.build_abandoned_cart, "append",
                                          lambda df, _id: seen.extend(df.collect()))
            self.write_events(src, "a.json", self.sessions())
            run()
            self.write_events(src, "b.json", [click(T0 + timedelta(minutes=10), "D", "page_view")])  # watermark avance
            run()
            run()
        self.assertEqual([r["entity_key"] for r in seen], ["A"])


# =====================================================================  bronze_ingest.py
class TestBronze(SparkTestCase):

    def test_bronze_keeps_raw_value_and_unreadable_messages(self):
        import bronze_ingest
        ev = event("page_view", {"session_id": "s-1"}, T0, key="s-1")
        rows = bronze_ingest.build_bronze(self.kafka_rows("clickstream", [ev, "{pas du json"])).collect()
        self.assertEqual(len(rows), 2)                                  # rien n'est perdu
        good, bad = sorted(rows, key=lambda r: r["kafka_offset"])
        self.assertEqual(json.loads(good["value"]), ev)                 # JSON intact
        self.assertEqual((good["event_id"], good["event_type"], good["key"]), (ev["event_id"], "page_view", "s-1"))
        self.assertIsNone(bad["event_id"])
        self.assertEqual(bad["value"], "{pas du json")
        self.assertEqual(good["ingest_date"], good["kafka_ts"].date())

    def test_bronze_delta_sink_is_idempotent_on_restart(self):
        """Vrai sink Delta en streaming : un redémarrage sur le même checkpoint n'écrit rien en double."""
        import tempfile
        from pyspark.sql import functions as F
        import bronze_ingest
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as ckpt, \
                tempfile.TemporaryDirectory() as table:

            def run():
                kafka_like = (self.spark.readStream.format("text").load(src)
                              .select(F.lit(None).cast("binary").alias("key"), F.col("value").cast("binary").alias("value"),
                                      F.lit("clickstream").alias("topic"), F.lit(0).alias("partition"),
                                      F.lit(0).cast("long").alias("offset"), F.current_timestamp().alias("timestamp")))
                (bronze_ingest.build_bronze(kafka_like).writeStream.format("delta").outputMode("append")
                 .partitionBy("topic", "ingest_date").option("checkpointLocation", ckpt)
                 .trigger(availableNow=True).start(table).awaitTermination())
                return self.spark.read.format("delta").load(table).count()

            self.write_events(src, "a.json", [event("page_view", {"session_id": s}, T0) for s in ("a", "b")])
            self.assertEqual(run(), 2)
            self.assertEqual(run(), 2)                                   # redémarrage : pas de doublon
            self.write_events(src, "b.json", [event("page_view", {"session_id": "c"}, T0)])
            self.assertEqual(run(), 3)
            self.assertIn("topic=clickstream", os.listdir(table))


# =====================================================================  progress_listener.py
class TestProgress(SparkTestCase):

    def test_progress_to_row_computes_kafka_lag(self):
        import progress_listener
        progress = {  # forme exacte du JSON de StreamingQueryProgress pour une source Kafka
            "id": "q-id", "runId": "6f1c2b9e-1d2a-4a7e-9b1f-0c3d4e5f6a7b", "name": "kpi_minute",
            "timestamp": "2026-12-13T20:00:30.000Z", "batchId": 7, "numInputRows": 136,
            "inputRowsPerSecond": float("nan"), "processedRowsPerSecond": 54.4,
            "durationMs": {"triggerExecution": 2500, "addBatch": 2100},
            "eventTime": {"watermark": "2026-12-13T19:58:00.000Z"},
            "stateOperators": [{"numRowsTotal": 3}, {"numRowsTotal": 2}],
            "sources": [{"description": "KafkaV2[Subscribe[orders.events]]",
                         "startOffset": {"orders.events": {"0": 100, "1": 100}},
                         "endOffset": {"orders.events": {"0": 186, "1": 150}},
                         "latestOffset": {"orders.events": {"0": 186, "1": 198}}}],
        }
        row = progress_listener.progress_to_row(progress)          # repli : latestOffset du rapport de Spark
        self.assertEqual(row["kafka_lag"], 48)                     # 0 + (198 - 150)
        self.assertEqual((row["query_name"], row["batch_id"], row["num_input_rows"]), ("kpi_minute", 7, 136))
        self.assertIsNone(row["input_rows_per_sec"])                # NaN -> NULL
        self.assertEqual((row["batch_duration_ms"], row["state_rows"]), (2500, 5))
        self.assertEqual(row["watermark"], datetime(2026, 12, 13, 19, 58, tzinfo=timezone.utc))

        # Vrais derniers offsets de Kafka (arrivés PENDANT le batch) : le lag que Spark ne voit pas
        real = {("orders.events", 0): 200, ("orders.events", 1): 210}
        row = progress_listener.progress_to_row(progress, latest=lambda t, p: real[(t, p)])
        self.assertEqual(row["kafka_lag"], 74)                     # (200 - 186) + (210 - 150)

    def test_listener_on_a_real_query(self):
        import tempfile
        import time
        import kpis
        import progress_listener
        rows: list = []
        listener = progress_listener.ProgressListener(sink=rows.append, probe_kafka=False)   # pas de Kafka ici
        self.spark.streams.addListener(listener)
        try:
            with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as ckpt:
                self.write_events(src, "a.json", [paid(T0 + timedelta(seconds=s), 1000) for s in (1, 2, 3)])
                self.run_stream(src, ckpt, "orders.events", kpis.build_kpi_minute, "update", lambda df, _id: None)
            for _ in range(30):                                     # les événements du listener sont asynchrones
                if any(r["batch_id"] == 0 for r in rows):
                    break
                time.sleep(0.5)
        finally:
            self.spark.streams.removeListener(listener)
        first = next(r for r in rows if r["batch_id"] == 0)
        # Le listener reçoit et décode une VRAIE progression. num_input_rows n'est pas vérifié ici : avec la source
        # fichier de ce test, Spark rapporte 0 (il ne relie pas cette source à son exécution) ; avec Kafka il est
        # exact, et c'est contrôlé en réel dans analytics.stream_progress (étape F).
        self.assertIsInstance(first["num_input_rows"], int)
        self.assertIsNone(first["kafka_lag"])                       # source fichier : pas de lag Kafka
        self.assertGreater(first["batch_duration_ms"], 0)
        uuid.UUID(first["run_id"])                                  # run_id valide (colonne uuid en base)


if __name__ == "__main__":
    unittest.main(verbosity=2)
