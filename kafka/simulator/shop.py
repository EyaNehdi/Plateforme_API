"""Faux visiteurs d'une boutique, pour la démo.

Le front de Market est un back-office : aucune boutique n'envoie de clics. Ce module joue les
visiteurs :
  - leurs CLICS (page_view, add_to_cart, checkout_started, purchase) vont directement dans le topic
    clickstream, au format du contrat (contracts/events/clickstream.schema.json) ;
  - leurs COMMANDES passent par la vraie passerelle (POST /v1/orders) : ce sont les services qui
    publient orders/payments/inventory.events. Tous les chiffres restent ceux des vraies bases.

Aucune entrée/sortie ici : `emit` (publication Kafka) et `place_order` (appel HTTP) sont donnés
par l'appelant, ce qui permet de tester les sessions sans Kafka ni services (tests/test_simulator.py).
"""
from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

TOPIC = "clickstream"
SOURCE = "storefront-simulator"
USER_AGENTS = ["Mozilla/5.0 (Windows NT 10.0)", "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0)",
               "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5)"]


@dataclass
class Product:
    product_id: int
    name: str
    price_cents: int
    is_ticket: bool          # catégorie Billetterie = une catégorie de places de concert


def click_event(event_type: str, session_id: str, **payload) -> dict:
    """Un clic au format du contrat. Clé de partition = session_id (toute la session dans une partition)."""
    return {
        "event_id": str(uuid.uuid4()), "event_type": event_type, "event_version": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "source": SOURCE, "key": session_id,
        "payload": {"session_id": session_id, **payload},
    }


class Shop:
    """emit(topic, key, event) publie un événement ; place_order(customer_id, items) renvoie le statut
    final de la commande : "paid", "payment_failed", "out_of_stock" ou "error"."""

    def __init__(self, products: list[Product], customers: list[int], emit: Callable, place_order: Callable,
                 rng: random.Random | None = None):
        self.tickets = [p for p in products if p.is_ticket]
        self.merch = [p for p in products if not p.is_ticket]
        self.customers = customers
        self.emit = emit
        self.place_order = place_order
        self.rng = rng or random.Random()

    def _click(self, event_type: str, session: dict, **payload):
        event = click_event(event_type, session["id"], customer_id=session["customer"],
                            user_agent=session["agent"], **payload)
        self.emit(TOPIC, session["id"], event)

    def visit(self, *, buy: bool, customer_id: int | None = None, ticket: Product | None = None,
              quantity: int | None = None, with_merch: bool | None = None) -> str:
        """Une session : page du concert, panier, puis commande (buy=True) ou départ sans payer.

        Renvoie "abandoned" ou le statut de la commande. Un abandon n'envoie PLUS RIEN : Spark ferme la
        session après ABANDONED_CART_GAP sans activité et lève l'alerte ABANDONED_CART.
        """
        rng = self.rng
        customer = customer_id or rng.choice(self.customers)
        session = {"id": str(uuid.uuid4()), "customer": str(customer), "agent": rng.choice(USER_AGENTS)}
        ticket = ticket or rng.choice(self.tickets)
        qty = quantity or rng.choice([1, 1, 2, 2, 3])

        self._click("page_view", session, page=f"/catalog/{ticket.product_id}", product_id=str(ticket.product_id))
        self._click("add_to_cart", session, product_id=str(ticket.product_id), quantity=qty, price_cents=ticket.price_cents)
        items = [{"productId": ticket.product_id, "quantity": qty}]
        if self.merch and (with_merch if with_merch is not None else rng.random() < 0.35):
            m = rng.choice(self.merch)
            self._click("add_to_cart", session, product_id=str(m.product_id), sku=str(m.product_id),
                        quantity=1, price_cents=m.price_cents)
            items.append({"productId": m.product_id, "quantity": 1})

        if not buy:
            return "abandoned"
        self._click("checkout_started", session)
        status = self.place_order(customer, items)
        if status == "paid":
            self._click("purchase", session, product_id=str(ticket.product_id), quantity=qty)
        return status
