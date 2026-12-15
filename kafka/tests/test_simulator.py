"""Tests du simulateur de démo (simulator/shop.py) sans Kafka ni services : les clics qu'il publie
respectent le contrat clickstream, et ses commandes partent seulement quand le visiteur achète.
"""
from __future__ import annotations

import json
import pathlib
import random
import sys
from collections import Counter

from jsonschema import Draft202012Validator, FormatChecker

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "simulator"))
from shop import Product, Shop  # noqa: E402

CONTRACTS = ROOT / "contracts" / "events"
FORMATS = FormatChecker()
ENVELOPE = Draft202012Validator(json.loads((CONTRACTS / "envelope.schema.json").read_text(encoding="utf-8")),
                                format_checker=FORMATS)
CLICK_SCHEMA = json.loads((CONTRACTS / "clickstream.schema.json").read_text(encoding="utf-8"))
CLICKS = Draft202012Validator(CLICK_SCHEMA, format_checker=FORMATS)

PRODUCTS = [Product(3, "Gradins", 4500, True), Product(4, "Balcon", 3500, True),
            Product(5, "T-shirt", 2500, False), Product(8, "Poster", 900, False)]


def make_shop(order_status: str = "paid", seed: int = 1):
    sent, orders = [], []

    def emit(topic, key, event):
        sent.append((topic, key, event))

    def place_order(customer_id, items):
        orders.append((customer_id, items))
        return order_status

    return Shop(PRODUCTS, [1, 2, 3], emit, place_order, random.Random(seed)), sent, orders


def test_every_click_follows_the_contract():
    shop, sent, _orders = make_shop()
    for i in range(200):
        shop.visit(buy=i % 2 == 0)
    assert sent
    for topic, key, ev in sent:
        assert topic == "clickstream"
        assert not list(ENVELOPE.iter_errors(ev)), ev
        assert not list(CLICKS.iter_errors(ev["payload"])), ev
        assert ev["event_type"] in CLICK_SCHEMA["x-event-types"]
        assert key == ev["key"] == ev["payload"]["session_id"]      # clé de partition = session
        assert ev["occurred_at"].endswith("Z")
    assert len({ev["event_id"] for _t, _k, ev in sent}) == len(sent)


def test_abandoned_cart_sends_no_checkout_and_no_order():
    shop, sent, orders = make_shop()
    assert shop.visit(buy=False) == "abandoned"
    types = [ev["event_type"] for _t, _k, ev in sent]
    assert types[0] == "page_view" and "add_to_cart" in types
    assert "checkout_started" not in types and not orders


def test_paid_visit_orders_through_the_api_then_clicks_purchase():
    shop, sent, orders = make_shop("paid")
    assert shop.visit(buy=True, customer_id=2, ticket=PRODUCTS[1], quantity=4, with_merch=True) == "paid"
    customer, items = orders[0]
    assert customer == 2 and items[0] == {"productId": 4, "quantity": 4} and len(items) == 2
    types = [ev["event_type"] for _t, _k, ev in sent]
    assert types == ["page_view", "add_to_cart", "add_to_cart", "checkout_started", "purchase"]
    assert all(ev["payload"]["customer_id"] == "2" for _t, _k, ev in sent)


def test_refused_payment_has_no_purchase_click():
    shop, sent, _orders = make_shop("payment_failed")
    assert shop.visit(buy=True) == "payment_failed"
    assert Counter(ev["event_type"] for _t, _k, ev in sent)["purchase"] == 0
