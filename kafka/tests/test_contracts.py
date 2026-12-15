"""Tests du contrat d'événements : mock_producer.py doit publier EXACTEMENT ce que dit contracts/events/.

On rejoue le vrai code du producteur (visit + Emitter) sans Kafka : l'Emitter écrit dans une liste.
Les mêmes règles s'appliqueront aux vrais services de P1/P2 le jour de l'intégration.

    python -m pytest tests -v
"""
from __future__ import annotations

import hashlib
import json
import pathlib
import random
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

import pytest
from jsonschema import Draft202012Validator, FormatChecker

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import mock_producer as mp  # noqa: E402

CONTRACTS = ROOT / "contracts" / "events"
TOPICS = ["orders.events", "payments.events", "inventory.events", "catalog.events", "clickstream", "alerts"]
FORMATS = FormatChecker()  # sans lui, jsonschema ignore "uuid", "email"...


def load(name: str) -> dict:
    return json.loads((CONTRACTS / f"{name}.schema.json").read_text(encoding="utf-8"))


ENVELOPE = Draft202012Validator(load("envelope"), format_checker=FORMATS)
PAYLOADS = {t: Draft202012Validator(load(t), format_checker=FORMATS) for t in TOPICS}
EVENT_TYPES = {t: set(load(t)["x-event-types"]) for t in TOPICS}


# --------------------------------------------------------------------------- génération des flux
def run(scenario: str, visits: int, seed: int, late: float = 0.0) -> list[tuple[str, dict]]:
    """Rejoue `visits` visites du producteur et renvoie [(topic, événement)] dans l'ordre de publication."""
    rng = random.Random(seed)
    sink: list = []
    emit = mp.Emitter(producer=None, late_ratio=late, rng=rng, sink=sink)
    world = mp.World.demo()
    for _ in range(visits):
        mp.visit(world, emit, scenario, rng, refuse_above=40000, failure_rate=0.05)
    return sink


SCENARIOS = {
    "normal": dict(scenario="normal", visits=500, seed=1),
    "onsale": dict(scenario="onsale", visits=400, seed=42),     # épuise le produit 3 (340 places)
    "refusals": dict(scenario="refusals", visits=60, seed=3),   # 10 billets -> refus > 400 EUR
    "abandon_late": dict(scenario="abandon", visits=200, seed=4, late=0.2),
}


@pytest.fixture(scope="module", params=list(SCENARIOS))
def stream(request):
    return run(**SCENARIOS[request.param])


def by_order(stream):
    """order_id -> liste des (topic, event_type) dans l'ordre."""
    out = defaultdict(list)
    for topic, ev in stream:
        oid = ev["payload"].get("order_id")
        if oid and topic != "clickstream":
            out[oid].append((topic, ev["event_type"]))
    return out


# --------------------------------------------------------------------------- 1. enveloppe
def test_envelope(stream):
    ids = Counter()
    for _topic, ev in stream:
        errors = list(ENVELOPE.iter_errors(ev))
        assert not errors, f"{ev['event_type']}: {errors[0].message}"
        # occurred_at : ISO 8601 en UTC avec "Z" (event time lu par Spark)
        assert ev["occurred_at"].endswith("Z")
        ts = datetime.fromisoformat(ev["occurred_at"])
        assert ts.utcoffset() == timezone.utc.utcoffset(None)
        ids[ev["event_id"]] += 1
    assert max(ids.values()) == 1, "event_id doit être unique (clé de dédoublonnage)"


# --------------------------------------------------------------------------- 2. payload par topic
def test_payload_matches_topic_schema(stream):
    assert stream, "le scénario n'a rien publié"
    for topic, ev in stream:
        assert topic in PAYLOADS, f"topic hors contrat : {topic}"
        assert ev["event_type"] in EVENT_TYPES[topic], f"{ev['event_type']} interdit dans {topic}"
        errors = list(PAYLOADS[topic].iter_errors(ev["payload"]))
        assert not errors, f"{topic}/{ev['event_type']}: {errors[0].json_path} {errors[0].message}"


def test_amounts_are_integer_cents(stream):
    for _topic, ev in stream:
        p = ev["payload"]
        for k in ("total_cents", "amount_cents", "price_cents"):
            if p.get(k) is not None:
                assert isinstance(p[k], int) and not isinstance(p[k], bool), f"{k} doit être un entier"
        if "lines" in p:
            assert all(isinstance(l["unit_price_cents"], int) for l in p["lines"])
            assert p["total_cents"] == sum(l["quantity"] * l["unit_price_cents"] for l in p["lines"])


def test_ids_are_database_keys(stream):
    """Option (a) : les identifiants sont les clés serial des bases, en texte ("42"), jamais des uuid."""
    for topic, ev in stream:
        p = ev["payload"]
        for k in ("order_id", "customer_id", "payment_id", "product_id", "warehouse_id"):
            if p.get(k) is not None:
                assert p[k].isdigit() and not p[k].startswith("0"), f"{topic}/{k}={p[k]!r}"
        for line in p.get("lines", []):
            assert line["product_id"].isdigit()


# --------------------------------------------------------------------------- 3. clés de partition
def test_partition_keys(stream):
    for topic, ev in stream:
        p = ev["payload"]
        if topic in ("orders.events", "payments.events"):
            expected = p["order_id"]
        elif topic == "inventory.events":
            expected = p["product_id"] if p["kind"] == "concert" else p["warehouse_id"]
        elif topic == "clickstream":
            expected = p["session_id"]
        else:
            continue
        assert ev["key"] == expected, f"{topic}/{ev['event_type']}: key={ev['key']} attendu {expected}"


# --------------------------------------------------------------------------- 4. données personnelles
def test_email_only_in_order_created(stream):
    created = 0
    for _topic, ev in stream:
        has_email = "customer_email" in ev["payload"]
        if ev["event_type"] == "order_created":
            assert has_email
            created += 1
        else:
            assert not has_email, f"email présent dans {ev['event_type']}"
            assert "@" not in json.dumps(ev), f"une adresse email fuit dans {ev['event_type']}"
    assert created > 0


# --------------------------------------------------------------------------- 5. pas de survente
def test_no_oversell(stream):
    sold_tickets = Counter()
    for topic, ev in stream:
        p = ev["payload"]
        if topic == "inventory.events" and p["kind"] == "concert":
            assert 0 <= p["sold"] + p["reserved"] <= p["capacity"], f"survente sur {p['product_id']}"
            assert 0 <= p["fill_rate"] <= 1
            assert p["fill_rate"] == round((p["sold"] + p["reserved"]) / p["capacity"], 4)
        if topic == "inventory.events" and p["kind"] == "merch":
            assert p["sku_available"] >= 0, f"stock négatif sur {p['sku']}"
            assert 0 <= p["fill_rate"] <= 1
        if ev["event_type"] == "seats_sold":
            sold_tickets[p["product_id"]] += p["quantity"]
    for pid, n in sold_tickets.items():
        capacity = mp.CONCERTS[pid]["capacity"]
        assert n <= capacity, f"{pid}: {n} billets vendus pour {capacity} places"


def test_onsale_reaches_sold_out_without_oversell():
    stream = run(**SCENARIOS["onsale"])
    types = Counter(ev["event_type"] for _t, ev in stream)
    pid = mp.ONSALE_PRODUCT
    assert types["order_out_of_stock"] > 0, f"le scénario onsale doit épuiser le produit {pid}"
    last = [ev["payload"] for _t, ev in stream if ev["payload"].get("product_id") == pid
            and ev["payload"].get("kind") == "concert"][-1]
    assert last["sold"] <= mp.CONCERTS[pid]["capacity"] and last["fill_rate"] >= 0.9


# --------------------------------------------------------------------------- 6. Saga
def test_saga_sequences(stream):
    for oid, seq in by_order(stream).items():
        types = [t for _topic, t in seq]
        assert types[0] == "order_created", f"{oid}: la Saga doit commencer par order_created"
        final = types[-1]
        if "order_out_of_stock" in types:
            # échec à la réservation : rien n'est réservé, pas de paiement
            assert types == ["order_created", "order_out_of_stock"], f"{oid}: {types}"
        elif "payment_refused" in types:
            # compensation : chaque réservation est rendue, aucune vente
            reserved = sum(t.endswith("_reserved") for t in types)
            released = sum(t.endswith("_released") for t in types)
            assert reserved == released > 0, f"{oid}: {reserved} réservés / {released} rendus"
            assert not any(t.endswith("_sold") for t in types) and "order_paid" not in types
            assert final == "order_payment_failed"
            assert types.index("payment_refused") < types.index(next(t for t in types if t.endswith("_released")))
        else:
            assert "payment_authorized" in types, f"{oid}: {types}"
            reserved = sum(t.endswith("_reserved") for t in types)
            sold = sum(t.endswith("_sold") for t in types)
            assert reserved == sold > 0 and not any(t.endswith("_released") for t in types)
            assert final == "order_paid"


def test_counts_are_consistent(stream):
    """Les compteurs que Spark recoupera : order_paid = payment_authorized = purchase."""
    c = Counter(ev["event_type"] for _t, ev in stream)
    assert c["order_paid"] == c["payment_authorized"] == c["purchase"]
    assert c["order_payment_failed"] == c["payment_refused"]
    assert c["order_created"] == c["checkout_started"]
    assert c["order_created"] == c["order_paid"] + c["order_payment_failed"] + c["order_out_of_stock"]


# --------------------------------------------------------------------------- 7. format des alertes
def test_alert_envelope_example():
    """Le format que Spark publiera dans le topic alerts (alert_id = md5(type|clé|début de fenêtre))."""
    ws = "2026-12-13T20:00:00.000Z"
    alert_id = hashlib.md5(f"CONCERT_NEARLY_SOLD_OUT|3|{ws}".encode()).hexdigest()
    ev = {"event_id": "6f1c2b9e-1d2a-4a7e-9b1f-0c3d4e5f6a7b", "event_type": "alert_raised", "event_version": 1,
          "occurred_at": ws, "source": "spark-streaming", "key": "3",
          "payload": {"alert_id": alert_id, "alert_type": "CONCERT_NEARLY_SOLD_OUT", "severity": "critical",
                      "entity_key": "3", "message": "Concert 3 rempli à 95 %", "metric_value": 0.95,
                      "window_start": ws, "window_end": "2026-12-13T20:01:00.000Z"}}
    assert not list(ENVELOPE.iter_errors(ev))
    assert not list(PAYLOADS["alerts"].iter_errors(ev["payload"]))
