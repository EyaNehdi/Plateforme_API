"""Zone curated : contrôles qualité de chaque jeu de la zone staging.

Chaque règle dit quand une LIGNE est valide. Une ligne qui échoue à au moins une règle part dans les
rejets (curated/_rejects/<jeu>) avec la liste des règles en échec ; les autres vont dans curated.
Chaque règle donne une ligne de analytics.quality_report : lignes contrôlées, lignes en échec.

Deux niveaux :
  - règles de ligne (non nulle, unique, plage de valeurs, clé présente dans une autre source) ;
  - contrôles de jeu (volume minimal, rapprochement PostgreSQL / Kafka), qui ne rejettent rien
    mais apparaissent dans le rapport.
Le batch s'arrête AVANT la zone consumption si un jeu qui l'alimente dépasse MAX_REJECT_RATE de rejets,
ou si un jeu obligatoire est vide : on ne publie pas de chiffres faux (batch_app.BLOCKING_DATASETS).

Logique pure (pas d'E/S), testée dans tests/test_batch_logic.py.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

ORDER_STATUSES = ["PENDING", "PAID", "PREPARING", "PAYMENT_FAILED", "DELIVERED", "CANCELLED"]
PAID_STATUSES = ["PAID", "PREPARING", "DELIVERED"]      # commande payée, quelle que soit la suite
PAYMENT_STATUSES = ["ACCEPTED", "REFUSED"]
ITEM_TYPES = ["TICKET", "MERCH"]
# kafka/contracts/events/generate_schemas.py
ORDER_EVENT_TYPES = ["order_created", "order_paid", "order_payment_failed", "order_out_of_stock", "order_cancelled"]
REF_PREFIX = "_ref_"


@dataclass
class Rule:
    name: str
    condition: Column          # vraie quand la ligne est valide ; NULL compte comme un échec
    description: str


@dataclass
class CheckResult:
    dataset: str
    valid: DataFrame
    rejected: DataFrame
    rows: int
    rejected_rows: int
    report: list[dict]

    @property
    def reject_rate(self) -> float:
        return self.rejected_rows / self.rows if self.rows else 0.0


# =====================================================================  colonnes d'aide
def unique(key: str) -> Column:
    return F.count(F.lit(1)).over(Window.partitionBy(key)) == 1


def with_reference(df: DataFrame, column: str, ref: DataFrame, ref_column: str, name: str) -> DataFrame:
    """Ajoute _ref_<name> = la valeur de `column` existe dans `ref`. Une valeur NULL n'a pas de référence
    à vérifier (vrai) : c'est la règle not_null qui la refuse si elle est obligatoire."""
    keys = ref.select(F.col(ref_column).alias(f"{REF_PREFIX}{name}_key")).distinct()
    joined = df.join(keys, df[column] == keys[f"{REF_PREFIX}{name}_key"], "left")
    return (joined.withColumn(f"{REF_PREFIX}{name}",
                              F.col(column).isNull() | F.col(f"{REF_PREFIX}{name}_key").isNotNull())
                  .drop(f"{REF_PREFIX}{name}_key"))


def ref(name: str) -> Column:
    return F.col(f"{REF_PREFIX}{name}")


# =====================================================================  moteur
def check(df: DataFrame, dataset: str, rules: list[Rule], run_id: str) -> CheckResult:
    flags = [F.when(~F.coalesce(r.condition, F.lit(False)), F.lit(r.name)) for r in rules]
    flagged = df.withColumn("_failed", F.array_compact(F.array(*flags))).cache()

    totals = flagged.agg(
        F.count(F.lit(1)).alias("_rows"),
        F.sum((F.size("_failed") > 0).cast("long")).alias("_rejected"),
        *[F.sum(F.array_contains("_failed", r.name).cast("long")).alias(r.name) for r in rules],
    ).first()
    rows = int(totals["_rows"])
    rejected_rows = int(totals["_rejected"] or 0)

    helpers = [c for c in flagged.columns if c.startswith(REF_PREFIX)]
    valid = flagged.filter(F.size("_failed") == 0).drop("_failed", *helpers)
    rejected = (flagged.filter(F.size("_failed") > 0)
                .withColumnRenamed("_failed", "rejected_rules")
                .withColumn("run_id", F.lit(run_id))
                .drop(*helpers))
    report = [{
        "run_id": run_id, "dataset": dataset, "check_name": r.name, "rows_checked": rows,
        "rows_failed": int(totals[r.name] or 0), "passed": int(totals[r.name] or 0) == 0,
        "details": r.description,
    } for r in rules]
    return CheckResult(dataset, valid, rejected, rows, rejected_rows, report)


def dataset_check(run_id: str, dataset: str, name: str, rows: int, failed: int, details: str) -> dict:
    return {"run_id": run_id, "dataset": dataset, "check_name": name, "rows_checked": rows,
            "rows_failed": failed, "passed": failed == 0, "details": details}


# =====================================================================  règles par jeu
def customers_rules() -> list[Rule]:
    return [
        Rule("customer_id_not_null", F.col("customer_id").isNotNull(), "identifiant client présent"),
        Rule("customer_id_unique", unique("customer_id"), "un client = une ligne"),
        Rule("customer_code_not_null", F.col("customer_code").isNotNull(),
             "email présent à la source, donc code pseudonyme calculé"),
    ]


def prepare_orders(orders: DataFrame, customers: DataFrame) -> DataFrame:
    return with_reference(orders, "customer_id", customers, "customer_id", "customer")


def orders_rules() -> list[Rule]:
    return [
        Rule("order_id_unique", F.col("order_id").isNotNull() & unique("order_id"), "une commande = une ligne"),
        Rule("customer_exists", F.col("customer_id").isNotNull() & ref("customer"), "le client existe"),
        Rule("status_valid", F.col("status").isin(ORDER_STATUSES), f"statut parmi {ORDER_STATUSES}"),
        Rule("total_not_negative", F.col("total_cents") >= 0, "montant total >= 0"),
        Rule("created_at_not_in_future",
             F.col("created_at").isNotNull() & (F.col("created_at") <= F.current_timestamp() + F.expr("INTERVAL 5 MINUTES")),
             "date de création connue et pas dans le futur"),
    ]


def prepare_order_items(items: DataFrame, orders: DataFrame, products: DataFrame) -> DataFrame:
    with_order = with_reference(items, "order_id", orders, "order_id", "order")
    categories = products.select(F.col("product_id").alias("_ref_product_key"),
                                 F.col("is_ticket").alias("_ref_is_ticket"))
    joined = with_order.join(categories, with_order["product_id"] == categories["_ref_product_key"], "left")
    return (joined.withColumn("_ref_product", F.col("_ref_product_key").isNotNull())
                  .drop("_ref_product_key"))


def order_items_rules() -> list[Rule]:
    type_matches = (F.col("item_type") == F.when(F.col("_ref_is_ticket"), F.lit("TICKET")).otherwise(F.lit("MERCH")))
    return [
        Rule("item_id_unique", F.col("item_id").isNotNull() & unique("item_id"), "une ligne de commande = une ligne"),
        Rule("order_exists", ref("order"), "la commande existe"),
        Rule("product_in_catalog", ref("product"), "le produit existe dans le catalogue (MongoDB)"),
        Rule("quantity_positive", F.col("quantity") > 0, "quantité > 0"),
        Rule("price_not_negative", F.col("unit_price_cents") >= 0, "prix unitaire >= 0"),
        Rule("item_type_valid", F.col("item_type").isin(ITEM_TYPES), f"type parmi {ITEM_TYPES}"),
        Rule("item_type_matches_catalog", ~ref("product") | type_matches,
             "TICKET si le produit est en catégorie Billetterie, MERCH sinon"),
    ]


def prepare_payments(payments: DataFrame, orders: DataFrame) -> DataFrame:
    return with_reference(payments, "order_id", orders, "order_id", "order")


def payments_rules() -> list[Rule]:
    return [
        Rule("payment_id_unique", F.col("payment_id").isNotNull() & unique("payment_id"), "un paiement = une ligne"),
        Rule("order_exists", F.col("order_id").isNotNull() & ref("order"), "la commande payée existe"),
        Rule("amount_not_negative", F.col("amount_cents") >= 0, "montant >= 0"),
        Rule("status_valid", F.col("status").isin(PAYMENT_STATUSES), f"statut parmi {PAYMENT_STATUSES}"),
    ]


def products_rules() -> list[Rule]:
    concert_info = (~F.col("is_ticket")) | (F.col("event_at").isNotNull() & F.col("venue").isNotNull())
    return [
        Rule("product_id_unique", F.col("product_id").isNotNull() & unique("product_id"), "un produit = un document"),
        Rule("name_not_empty", F.length("name") > 0, "nom renseigné"),
        Rule("category_not_null", F.col("category").isNotNull(), "catégorie renseignée"),
        Rule("price_not_negative", F.col("price_cents") >= 0, "prix >= 0"),
        Rule("concert_has_date_and_venue", concert_info, "un billet a une date et une salle"),
    ]


def prepare_stock(stock: DataFrame, products: DataFrame) -> DataFrame:
    return with_reference(stock, "product_id", products, "product_id", "product")


def stock_rules() -> list[Rule]:
    return [
        Rule("product_in_catalog", F.col("product_id").isNotNull() & ref("product"),
             "le produit en stock existe dans le catalogue (MongoDB)"),
        Rule("quantities_not_negative",
             (F.col("available") >= 0) & (F.col("reserved") >= 0) & (F.col("sold") >= 0),
             "disponible, réservé et vendu >= 0"),
    ]


def order_events_rules() -> list[Rule]:
    return [
        Rule("event_id_not_null", F.col("event_id").isNotNull(), "message lisible (event_id présent)"),
        Rule("event_type_valid", F.col("event_type").isin(ORDER_EVENT_TYPES), "type d'événement connu"),
        Rule("occurred_at_not_null", F.col("occurred_at").isNotNull(), "date de l'événement lisible"),
        Rule("order_id_not_null", F.col("order_id").isNotNull(), "commande identifiée"),
    ]


def public_holidays_rules() -> list[Rule]:
    return [
        Rule("date_unique", F.col("holiday_date").isNotNull() & unique("holiday_date"), "un jour férié par date"),
        Rule("name_not_empty", F.length("holiday_name") > 0, "nom du jour férié renseigné"),
    ]


def school_holidays_rules() -> list[Rule]:
    return [
        Rule("dates_ordered", F.col("start_date") < F.col("end_date"), "début avant reprise"),
        Rule("city_not_null", F.col("city").isNotNull(), "ville renseignée"),
    ]


# =====================================================================  contrôles de jeu
def reconcile_paid_orders(orders: DataFrame, events: DataFrame) -> tuple[int, int, str]:
    """Rapprochement des deux chemins de la donnée : commandes payées dans PostgreSQL (batch)
    contre événements order_paid dans Kafka (streaming), pour les commandes créées depuis le premier
    événement Kafka (les plus anciennes datent d'avant la mise en service de Kafka).
    Renvoie (commandes contrôlées, commandes sans événement, détail)."""
    first = events.filter(F.col("event_type") == "order_created").agg(F.min("occurred_at")).first()[0]
    if first is None:
        return 0, 0, "aucun événement order_created : rapprochement impossible"
    paid = orders.filter(F.col("status").isin(PAID_STATUSES) & (F.col("created_at") >= F.lit(first)))
    with_event = events.filter(F.col("event_type") == "order_paid").select("order_id").distinct()
    missing = paid.join(with_event, "order_id", "left_anti")
    n_paid, n_missing = paid.count(), missing.count()
    sample = [r.order_id for r in missing.select("order_id").orderBy("order_id").limit(10).collect()]
    return n_paid, n_missing, (f"{n_paid} commandes payées depuis {first.isoformat()}Z, "
                               f"{n_missing} sans événement order_paid" + (f" (ex. {sample})" if sample else ""))
