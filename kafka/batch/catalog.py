"""Catalogue de données : chaque jeu du lakehouse, d'où il vient, qui en répond, s'il contient des
données personnelles. Le batch y ajoute le nombre de lignes et le schéma réels à chaque exécution
(analytics.data_catalog).

Nom d'un jeu = son chemin dans le bucket lakehouse, avec des points : raw.postgres.orders
-> s3a://lakehouse/raw/postgres/orders.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Dataset:
    name: str
    source: str
    owner: str
    description: str
    contains_pii: bool = False
    fmt: str = "delta"

    @property
    def zone(self) -> str:
        return self.name.split(".")[0]

    @property
    def relative_path(self) -> str:
        return self.name.replace(".", "/")


PII_NOTE = "email remplacé par customer_code (HMAC-SHA256, clé secrète) : plus d'identifiant direct"

DATASETS: list[Dataset] = [
    # ------------------------------------------------------------------ raw : copies telles quelles
    Dataset("raw.events", "Kafka : 6 topics (streaming bronze_events)", "data-platform",
            "Tous les événements Kafka, JSON brut, partitionnés par topic et jour", contains_pii=True),
    Dataset("raw.postgres.customers", "PostgreSQL orders.customers", "orders-service",
            "Copie quotidienne des clients (nom, email)", contains_pii=True),
    Dataset("raw.postgres.orders", "PostgreSQL orders.orders", "orders-service", "Copie quotidienne des commandes"),
    Dataset("raw.postgres.order_items", "PostgreSQL orders.order_items", "orders-service",
            "Copie quotidienne des lignes de commande"),
    Dataset("raw.postgres.payments", "PostgreSQL payments.payments", "payment-service",
            "Copie quotidienne des paiements"),
    Dataset("raw.postgres.stock", "PostgreSQL inventory.stock", "inventory-service", "Copie quotidienne du stock"),
    Dataset("raw.postgres.reservations", "PostgreSQL inventory.reservations", "inventory-service",
            "Copie quotidienne des réservations de stock"),
    Dataset("raw.mongo.catalog", "MongoDB market.catalog", "catalog-service",
            "Copie quotidienne du catalogue, un document JSON par produit (semi-structuré)"),
    Dataset("raw.external.public_holidays", "calendrier.api.gouv.fr (Licence Ouverte 2.0)", "data-platform",
            "Jours fériés de métropole"),
    Dataset("raw.external.school_holidays", "data.education.gouv.fr fr-en-calendrier-scolaire (Licence Ouverte 2.0)",
            "data-platform", "Vacances scolaires des villes de concert (Paris, Lyon, Lille)"),
    # ------------------------------------------------------------------ staging : nettoyé, typé, pseudonymisé
    Dataset("staging.customers", "raw.postgres.customers", "data-platform", f"Clients : {PII_NOTE}"),
    Dataset("staging.orders", "raw.postgres.orders", "data-platform", "Commandes typées, statut en majuscules, sale_date à Paris"),
    Dataset("staging.order_items", "raw.postgres.order_items", "data-platform", "Lignes de commande, avec montant de ligne"),
    Dataset("staging.payments", "raw.postgres.payments", "data-platform", "Paiements typés"),
    Dataset("staging.stock", "raw.postgres.stock + raw.postgres.reservations", "data-platform",
            "Stock par produit : disponible, réservé, vendu, capacité"),
    Dataset("staging.products", "raw.mongo.catalog", "data-platform", "Produits du catalogue mis à plat (concert : artiste, salle, date)"),
    Dataset("staging.order_events", "raw.events (topic orders.events)", "data-platform",
            f"Événements de commande dédoublonnés par event_id ; {PII_NOTE}"),
    Dataset("staging.public_holidays", "raw.external.public_holidays", "data-platform", "Jours fériés typés"),
    Dataset("staging.school_holidays", "raw.external.school_holidays", "data-platform",
            "Périodes de vacances par ville, en jours à Paris (fin exclue)"),
    # ------------------------------------------------------------------ curated : contrôlé
    *[Dataset(f"curated.{n}", f"staging.{n}", "data-platform",
              f"staging.{n} sans les lignes rejetées par les contrôles qualité (rejets : curated.rejects.{n})")
      for n in ["customers", "orders", "order_items", "payments", "stock", "products", "order_events",
                "public_holidays", "school_holidays"]],
    *[Dataset(f"curated.rejects.{n}", f"staging.{n}", "data-platform",
              f"Lignes de staging.{n} refusées par les contrôles qualité, avec les règles en échec (rejected_rules)",
              contains_pii=False)
      for n in ["customers", "orders", "order_items", "payments", "stock", "products", "order_events",
                "public_holidays", "school_holidays"]],
    # ------------------------------------------------------------------ consumption : agrégats
    Dataset("consumption.sales_by_concert", "curated.orders + curated.order_items + curated.stock", "data-platform",
            "Ventes par jour et catégorie de place, taux de remplissage cumulé (aussi dans analytics.sales_by_concert)"),
    Dataset("consumption.merch_attach_rate", "curated.orders + curated.order_items", "data-platform",
            "Part des commandes de billets avec du merch (aussi dans analytics.merch_attach_rate)"),
    Dataset("consumption.daily_sales", "curated.orders + curated.order_items + curated.public_holidays + curated.school_holidays",
            "data-platform", "Ventes par jour avec jours fériés et vacances (aussi dans analytics.daily_sales)"),
]

BY_NAME = {d.name: d for d in DATASETS}
CURATED_NAMES = ["customers", "orders", "order_items", "payments", "stock", "products", "order_events",
                 "public_holidays", "school_holidays"]


def catalog_row(dataset: Dataset, location: str, row_count: int, schema_json: str) -> dict:
    return {
        "dataset": dataset.name, "zone": dataset.zone, "location": location, "format": dataset.fmt,
        "owner": dataset.owner, "source": dataset.source, "description": dataset.description,
        "contains_pii": dataset.contains_pii, "row_count": row_count, "schema_json": schema_json,
    }
