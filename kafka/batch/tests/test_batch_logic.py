"""Tests de la logique du batch SANS MinIO ni bases : Spark local et petits DataFrames.

Les fonctions testées (staging, quality, consumption) sont celles que batch_app.py appelle.

Lancement, dans le conteneur Spark :
    docker compose exec -w /opt/jobs/batch spark-batch python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import json
import os
import sys
import unittest
import warnings
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import catalog  # noqa: E402
import consumption  # noqa: E402
import quality  # noqa: E402
import scheduler  # noqa: E402
import staging  # noqa: E402

KEY = b"k" * 32
UTC = timezone.utc


def ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC).replace(tzinfo=None)


class SparkTestCase(unittest.TestCase):
    spark: SparkSession

    @classmethod
    def setUpClass(cls):
        warnings.filterwarnings("ignore", category=ResourceWarning)
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-batch")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false")
                     .config("spark.ui.showConsoleProgress", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    def df(self, rows, schema):
        return self.spark.createDataFrame(rows, schema)

    # jeux staging minimaux, réutilisés par plusieurs tests
    def orders(self, rows):
        df = self.df([(o, c, s, t, ts(at)) for o, c, s, t, at in rows],
                     "order_id long, customer_id long, status string, total_cents long, created_at timestamp")
        return df.withColumn("sale_date", staging.sale_date(F.col("created_at")))

    def items(self, rows):
        return self.df([(i, o, p, t, q, u, q * u) for i, o, p, t, q, u in rows],
                       "item_id long, order_id long, product_id long, item_type string, quantity long, "
                       "unit_price_cents long, line_total_cents long")


# =====================================================================  staging
class TestPseudonymisation(SparkTestCase):
    def test_same_email_same_code_whatever_the_case_and_spaces(self):
        self.assertEqual(staging.pseudonymise(" Lina.Bernard@Example.com ", KEY),
                         staging.pseudonymise("lina.bernard@example.com", KEY))

    def test_code_depends_on_the_secret_key(self):
        self.assertNotEqual(staging.pseudonymise("a@b.fr", KEY), staging.pseudonymise("a@b.fr", b"x" * 32))

    def test_code_does_not_contain_the_email(self):
        code = staging.pseudonymise("lina.bernard@example.com", KEY)
        self.assertEqual(len(code), 64)
        self.assertNotIn("lina", code)

    def test_missing_email_gives_no_code(self):
        self.assertIsNone(staging.pseudonymise(None, KEY))
        self.assertIsNone(staging.pseudonymise("  ", KEY))

    def test_customers_keep_only_id_and_code(self):
        raw = self.df([(1, "Lina Bernard", "lina.bernard@example.com"), (1, "Lina Bernard", "lina.bernard@example.com")],
                      "id int, name string, email string")
        out = staging.build_customers(raw, KEY)
        self.assertEqual(out.columns, ["customer_id", "customer_code"])
        rows = out.collect()
        self.assertEqual(len(rows), 1)                   # doublon retiré
        self.assertEqual(rows[0].customer_code, staging.pseudonymise("lina.bernard@example.com", KEY))

    def test_events_get_the_same_code_as_the_database(self):
        event = {"event_id": "e1", "event_type": "order_created", "occurred_at": "2026-12-15T10:00:00.000Z",
                 "payload": {"order_id": "7", "customer_id": "1", "customer_email": "LINA.bernard@example.com",
                             "status": "PENDING", "total_cents": 6900}}
        raw = self.df([("orders.events", json.dumps(event), ts("2026-12-15T10:00:00Z")),
                       ("orders.events", json.dumps(event), ts("2026-12-15T10:00:01Z")),     # livré deux fois
                       ("clickstream", "{}", ts("2026-12-15T10:00:00Z"))],
                      "topic string, value string, kafka_ts timestamp")
        out = staging.build_order_events(raw, KEY).collect()
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].order_id, 7)
        self.assertEqual(out[0].customer_code, staging.pseudonymise("lina.bernard@example.com", KEY))
        self.assertNotIn("customer_email", staging.build_order_events(raw, KEY).columns)


class TestStaging(SparkTestCase):
    def test_orders_status_uppercase_and_paris_sale_date(self):
        raw = self.df([(1, 3, "paid", 6900, "k1", ts("2026-12-15T23:30:00Z"))],
                      "id int, customer_id int, status string, total_cents int, idempotency_key string, "
                      "created_at timestamp")
        row = staging.build_orders(raw).first()
        self.assertEqual(row.status, "PAID")
        self.assertEqual(row.sale_date, date(2026, 12, 16))      # 0 h 30 à Paris
        self.assertNotIn("idempotency_key", staging.build_orders(raw).columns)

    def test_stock_capacity_is_available_plus_reserved_plus_sold(self):
        stock = self.df([(4, None, 100, ts("2026-12-15T10:00:00Z"))],
                        "product_id int, warehouse_id int, quantity int, updated_at timestamp")
        res = self.df([(4, 30, "confirmed"), (4, 5, "reserved"), (4, 7, "released")],
                      "product_id int, quantity int, status string")
        row = staging.build_stock(stock, res).first()
        self.assertEqual((row.available, row.reserved, row.sold, row.capacity), (100, 5, 30, 135))

    def test_products_flatten_the_semi_structured_documents(self):
        concert = {"_id": {"$oid": "x"}, "product_id": 1, "name": " Fosse ", "category": "Billetterie",
                   "price_cents": 6900, "status": "active", "tags": ["concert"],
                   "attributes": {"artiste": "Nuit Électrique", "salle": "Zénith Paris", "ville": "Paris",
                                  "date": "2027-03-14T20:00:00Z", "placement": "debout"}}
        shirt = {"product_id": 5, "name": "T-shirt", "category": "Textile", "price_cents": 2500,
                 "status": "active", "attributes": {"tailles": ["S", "M"], "couleur": "noir"}}
        raw = self.df([(json.dumps(concert),), (json.dumps(shirt),)], "document string")
        rows = {r.product_id: r for r in staging.build_products(raw).collect()}
        self.assertEqual(rows[1].name, "Fosse")
        self.assertTrue(rows[1].is_ticket)
        self.assertEqual((rows[1].venue, rows[1].city), ("Zénith Paris", "Paris"))
        self.assertEqual(rows[1].event_at, ts("2027-03-14T20:00:00Z"))
        self.assertFalse(rows[5].is_ticket)
        self.assertIsNone(rows[5].venue)
        self.assertEqual(rows[5].tags, [])

    def test_school_holidays_in_paris_days_without_teachers_rows(self):
        cols = "description string, population string, start_date string, end_date string, location string, " \
               "zones string, annee_scolaire string"
        raw = self.df([
            ("Vacances de Noël", "-", "2026-12-18T23:00:00+00:00", "2027-01-03T23:00:00+00:00", "Paris", "Zone C", "2026-2027"),
            ("Vacances d'Été", "Enseignants", "2027-07-02T22:00:00+00:00", "2027-08-31T22:00:00+00:00", "Paris", "Zone C", "2026-2027"),
            ("Pont de l'Ascension", "-", "2027-05-06T22:00:00+00:00", "2027-05-06T22:00:00+00:00", "Paris", "Zone C", "2026-2027"),
        ], cols)
        rows = {r.description: r for r in staging.build_school_holidays(raw).collect()}
        self.assertNotIn("Vacances d'Été", rows)
        self.assertEqual((rows["Vacances de Noël"].start_date, rows["Vacances de Noël"].end_date),
                         (date(2026, 12, 19), date(2027, 1, 4)))           # samedi -> lundi de reprise
        self.assertEqual((rows["Pont de l'Ascension"].start_date, rows["Pont de l'Ascension"].end_date),
                         (date(2027, 5, 7), date(2027, 5, 8)))             # un jour


# =====================================================================  qualité
class TestQuality(SparkTestCase):
    def test_bad_rows_are_rejected_with_their_failed_rules(self):
        customers = self.df([(1, "c1")], "customer_id long, customer_code string")
        orders = self.orders([(10, 1, "PAID", 6900, "2026-12-15T10:00:00Z"),
                              (11, 99, "PAID", 100, "2026-12-15T10:00:00Z"),        # client inconnu
                              (12, 1, "WEIRD", -5, "2026-12-15T10:00:00Z"),         # statut + montant
                              (12, 1, "PAID", 5, "2026-12-15T10:00:00Z")])          # même id
        result = quality.check(quality.prepare_orders(orders, customers), "staging.orders",
                               quality.orders_rules(), "run-1")
        self.assertEqual((result.rows, result.rejected_rows), (4, 3))
        self.assertEqual([r.order_id for r in result.valid.collect()], [10])
        self.assertFalse(any(c.startswith(quality.REF_PREFIX) for c in result.valid.columns))
        failed = {r.order_id: set(r.rejected_rules) for r in result.rejected.collect() if r.status != "PAID"}
        self.assertEqual(failed[12], {"order_id_unique", "status_valid", "total_not_negative"})
        report = {r["check_name"]: r for r in result.report}
        self.assertEqual(report["customer_exists"]["rows_failed"], 1)
        self.assertEqual(report["order_id_unique"]["rows_failed"], 2)
        self.assertTrue(report["created_at_not_in_future"]["passed"])
        self.assertAlmostEqual(result.reject_rate, 0.75)

    def test_item_type_must_match_the_catalog_category(self):
        orders = self.orders([(10, 1, "PAID", 0, "2026-12-15T10:00:00Z")])
        products = self.df([(1, True), (5, False)], "product_id long, is_ticket boolean")
        items = self.items([(1, 10, 1, "TICKET", 1, 6900), (2, 10, 5, "TICKET", 1, 2500),
                            (3, 10, 77, "MERCH", 1, 100), (4, 11, 5, "MERCH", 1, 2500)])
        result = quality.check(quality.prepare_order_items(items, orders, products), "staging.order_items",
                               quality.order_items_rules(), "run-1")
        failed = {r.item_id: set(r.rejected_rules) for r in result.rejected.collect()}
        self.assertEqual(failed, {2: {"item_type_matches_catalog"}, 3: {"product_in_catalog"}, 4: {"order_exists"}})

    def test_reconciliation_finds_paid_orders_without_kafka_event(self):
        orders = self.orders([(1, 1, "PAID", 100, "2026-12-01T10:00:00Z"),      # avant Kafka : ignorée
                              (2, 1, "PAID", 100, "2026-12-15T10:00:00Z"),
                              (3, 1, "DELIVERED", 100, "2026-12-15T10:05:00Z"),  # payée, puis livrée
                              (4, 1, "CANCELLED", 100, "2026-12-15T10:06:00Z")])
        events = self.df([("order_created", ts("2026-12-14T00:00:00Z"), 2),
                          ("order_paid", ts("2026-12-15T10:00:01Z"), 2)],
                         "event_type string, occurred_at timestamp, order_id long")
        checked, missing, details = quality.reconcile_paid_orders(orders, events)
        self.assertEqual((checked, missing), (2, 1))
        self.assertIn("[3]", details)


# =====================================================================  consumption
class TestConsumption(SparkTestCase):
    def setUp(self):
        self.o = self.orders([(1, 1, "PAID", 13800, "2026-12-14T10:00:00Z"),
                              (2, 2, "DELIVERED", 9400, "2026-12-15T10:00:00Z"),
                              (3, 3, "PAYMENT_FAILED", 6900, "2026-12-15T11:00:00Z"),   # ne compte pas
                              (4, 1, "PAID", 2500, "2026-12-25T10:00:00Z")])            # merch seul, Noël
        self.i = self.items([(1, 1, 1, "TICKET", 2, 6900),
                             (2, 2, 1, "TICKET", 1, 6900), (3, 2, 5, "MERCH", 1, 2500),
                             (4, 3, 1, "TICKET", 1, 6900),
                             (5, 4, 5, "MERCH", 1, 2500)])
        self.stock = self.df([(1, None, 10)], "product_id long, warehouse_id long, capacity long")

    def test_sales_by_concert_with_cumulative_fill_rate(self):
        rows = {r.sale_date.isoformat(): r for r in
                consumption.build_sales_by_concert(self.o, self.i, self.stock).collect()}
        self.assertEqual(set(rows), {"2026-12-14", "2026-12-15"})
        self.assertEqual((rows["2026-12-14"].tickets_sold, rows["2026-12-14"].revenue_cents), (2, 13800))
        self.assertAlmostEqual(rows["2026-12-14"].fill_rate, 0.2)
        self.assertEqual(rows["2026-12-15"].orders, 1)           # la commande refusée est ignorée
        self.assertAlmostEqual(rows["2026-12-15"].fill_rate, 0.3)  # 2 + 1 billets sur 10
        self.assertEqual(rows["2026-12-15"].product_id, "1")

    def test_merch_attach_rate(self):
        rows = {r.sale_date.isoformat(): r for r in consumption.build_merch_attach_rate(self.o, self.i).collect()}
        self.assertEqual((rows["2026-12-14"].orders, rows["2026-12-14"].orders_with_merch), (1, 0))
        self.assertEqual((rows["2026-12-15"].orders, rows["2026-12-15"].orders_with_merch), (1, 1))
        self.assertAlmostEqual(rows["2026-12-15"].attach_rate, 1.0)

    def test_daily_sales_with_public_and_school_holidays(self):
        holidays = self.df([(date(2026, 12, 25), "Jour de Noël")], "holiday_date date, holiday_name string")
        school = self.df([("Paris", date(2026, 12, 19), date(2027, 1, 4)), ("Lyon", date(2026, 12, 19), date(2027, 1, 4))],
                         "city string, start_date date, end_date date")
        rows = {r.sale_date.isoformat(): r for r in
                consumption.build_daily_sales(self.o, self.i, holidays, school).collect()}
        self.assertEqual((rows["2026-12-15"].orders, rows["2026-12-15"].revenue_cents), (1, 9400))
        self.assertEqual((rows["2026-12-15"].tickets_sold, rows["2026-12-15"].merch_units), (1, 1))
        self.assertFalse(rows["2026-12-15"].is_public_holiday)
        self.assertIsNone(rows["2026-12-15"].school_holiday_cities)
        self.assertTrue(rows["2026-12-25"].is_public_holiday)
        self.assertEqual(rows["2026-12-25"].holiday_name, "Jour de Noël")
        self.assertEqual(rows["2026-12-25"].school_holiday_cities, "Lyon, Paris")


# =====================================================================  catalogue et planificateur (sans Spark)
class TestCatalogAndScheduler(unittest.TestCase):
    def test_every_dataset_has_a_known_zone_and_a_unique_name(self):
        names = [d.name for d in catalog.DATASETS]
        self.assertEqual(len(names), len(set(names)))
        self.assertTrue(all(d.zone in ("raw", "staging", "curated", "consumption") for d in catalog.DATASETS))
        for n in catalog.CURATED_NAMES:
            self.assertIn(f"staging.{n}", catalog.BY_NAME)
            self.assertIn(f"curated.{n}", catalog.BY_NAME)

    def test_personal_data_only_in_raw(self):
        self.assertEqual({d.zone for d in catalog.DATASETS if d.contains_pii}, {"raw"})

    def test_next_run_is_today_or_tomorrow_at_the_given_time(self):
        paris = ZoneInfo("Europe/Paris")
        self.assertEqual(scheduler.next_run(datetime(2026, 12, 15, 1, 0, tzinfo=paris), "02:00"),
                         datetime(2026, 12, 15, 2, 0, tzinfo=paris))
        self.assertEqual(scheduler.next_run(datetime(2026, 12, 15, 2, 0, tzinfo=paris), "02:00"),
                         datetime(2026, 12, 16, 2, 0, tzinfo=paris))


if __name__ == "__main__":
    unittest.main()
