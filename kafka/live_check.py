"""Contrôle de bout en bout : les VRAIS services publient-ils le contrat dans Kafka ?

Passe de vraies commandes par la passerelle (comme le front), puis lit dans Kafka les messages
apparus pendant le contrôle et vérifie chacun avec les JSON Schema de contracts/events/
(les mêmes règles que tests/test_contracts.py pour le faux producteur).

Scénarios : une commande payée (billet + merch), une refusée (> 200 EUR), une en rupture,
une mise à jour du catalogue. Crée de vraies lignes dans la base de dev.

    python kafka/live_check.py                    # identifiants admin lus dans le .env racine
    python kafka/live_check.py --gateway http://localhost:8000 --bootstrap localhost:29092
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time
from collections import Counter, defaultdict

import requests
from confluent_kafka import Consumer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker

ROOT = pathlib.Path(__file__).resolve().parent
CONTRACTS = ROOT / "contracts" / "events"
TOPICS = ["orders.events", "payments.events", "inventory.events", "catalog.events"]
FORMATS = FormatChecker()


def load(name: str) -> dict:
    return json.loads((CONTRACTS / f"{name}.schema.json").read_text(encoding="utf-8"))


ENVELOPE = Draft202012Validator(load("envelope"), format_checker=FORMATS)
PAYLOADS = {t: Draft202012Validator(load(t), format_checker=FORMATS) for t in TOPICS}
EVENT_TYPES = {t: set(load(t)["x-event-types"]) for t in TOPICS}


def read_env(path: pathlib.Path) -> dict:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            values[k.strip()] = v.strip()
    return values


# --------------------------------------------------------------------------- Kafka
def end_offsets(consumer: Consumer) -> dict[TopicPartition, int]:
    out = {}
    for topic in TOPICS:
        for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions:
            _low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            out[TopicPartition(topic, p)] = high
    return out


def read_new(consumer: Consumer, start: dict, end: dict) -> list[tuple[str, dict]]:
    """Messages entre les offsets du début et de la fin du contrôle, partition par partition."""
    events = []
    todo = [tp for tp in start if end[tp] > start[tp]]
    for tp in todo:
        consumer.assign([TopicPartition(tp.topic, tp.partition, start[tp])])
        while True:
            msg = consumer.poll(5)
            if msg is None:
                raise SystemExit(f"timeout en lisant {tp.topic}[{tp.partition}]")
            if msg.error():
                raise SystemExit(str(msg.error()))
            events.append((msg.topic(), json.loads(msg.value()), msg.key().decode()))
            if msg.offset() + 1 >= end[tp]:
                break
    return events


# --------------------------------------------------------------------------- vérifications
def check_event(topic: str, ev: dict, kafka_key: str) -> list[str]:
    errs = [f"enveloppe : {e.message}" for e in ENVELOPE.iter_errors(ev)]
    errs += [f"payload {e.json_path} : {e.message}" for e in PAYLOADS[topic].iter_errors(ev.get("payload", {}))]
    if ev.get("event_type") not in EVENT_TYPES[topic]:
        errs.append(f"{ev.get('event_type')} interdit dans {topic}")
    if not str(ev.get("occurred_at", "")).endswith("Z"):
        errs.append("occurred_at sans Z")
    if kafka_key != ev.get("key"):
        errs.append(f"clé Kafka {kafka_key!r} != key {ev.get('key')!r}")
    p = ev.get("payload", {})
    expected_key = {"orders.events": p.get("order_id"), "payments.events": p.get("order_id"),
                    "catalog.events": p.get("product_id"),
                    "inventory.events": p.get("product_id") if p.get("kind") == "concert" else p.get("warehouse_id")}[topic]
    if ev.get("key") != expected_key:
        errs.append(f"clé de partition {ev.get('key')!r}, attendu {expected_key!r}")
    if ("customer_email" in p) != (ev.get("event_type") == "order_created"):
        errs.append("email hors de order_created (ou absent de order_created)")
    return errs


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gateway", default="http://localhost:8000")
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--env", default=str(ROOT.parent / ".env"), help="fichier .env avec ADMIN_EMAIL / ADMIN_PASSWORD")
    args = ap.parse_args()

    env = read_env(pathlib.Path(args.env))
    s = requests.Session()
    r = s.post(f"{args.gateway}/v1/auth/login", json={"email": env["ADMIN_EMAIL"], "password": env["ADMIN_PASSWORD"]}, timeout=10)
    r.raise_for_status()
    s.headers["Authorization"] = f"Bearer {r.json()['accessToken']}"

    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "live-check", "enable.auto.commit": False})
    start = end_offsets(consumer)

    # ---- scénarios (produits du seed : 4 = Balcon 35 EUR, 5 = T-shirt 25 EUR, 2 = Carré Or, 8 places)
    def order(items, label):
        res = s.post(f"{args.gateway}/v1/orders", json={"customerId": 1, "items": items}, timeout=15)
        body = res.json()
        oid = body.get("id") or body.get("orderId")
        print(f"  {label:<28} HTTP {res.status_code}  commande {oid}  statut {body.get('status', body.get('error'))}")
        return str(oid) if oid else None

    print("Commandes passées par la passerelle :")
    paid = order([{"productId": 4, "quantity": 2}, {"productId": 5, "quantity": 1}], "payée (billets + merch)")
    refused = order([{"productId": 4, "quantity": 7}], "refusée (245 EUR > 200)")
    out_of_stock = order([{"productId": 2, "quantity": 100}], "rupture (100 places)")
    gql = s.post(f"{args.gateway}/v1/graphql", timeout=10, json={
        "query": "mutation { updateProduct(productId: 11, input: { tags: [\"merch\"] }) { productId } }"})
    print(f"  {'catalogue : produit 11 modifié':<28} HTTP {gql.status_code}")

    time.sleep(4)   # relais des outbox : une passe par seconde
    end = end_offsets(consumer)
    events = read_new(consumer, start, end)
    consumer.close()

    # ---- contrôle de chaque message
    print(f"\n{len(events)} nouveaux messages dans Kafka :")
    for (topic, etype), n in sorted(Counter((t, e["event_type"]) for t, e, _k in events).items()):
        print(f"  {topic:<18} {etype:<22} {n}")
    failures = []
    for topic, ev, key in events:
        for err in check_event(topic, ev, key):
            failures.append(f"{topic}/{ev.get('event_type')} : {err}")
    ids = Counter(ev["event_id"] for _t, ev, _k in events)
    failures += [f"event_id en double : {i}" for i, n in ids.items() if n > 1]

    # ---- la Saga de chaque commande se lit dans Kafka
    by_order = defaultdict(list)
    for topic, ev, _k in events:
        oid = ev["payload"].get("order_id")
        if oid:
            by_order[oid].append(f"{ev['event_type']}")
    expected = {
        paid: ["order_created", "seats_reserved", "merch_reserved", "payment_authorized", "seats_sold", "merch_sold", "order_paid"],
        refused: ["order_created", "seats_reserved", "payment_refused", "seats_released", "order_payment_failed"],
        out_of_stock: ["order_created", "order_out_of_stock"],
    }
    print("\nSaga lue dans Kafka :")
    for oid, want in expected.items():
        got = by_order.get(oid, [])
        ok = Counter(got) == Counter(want)
        print(f"  commande {oid} : {' > '.join(got)}  {'OK' if ok else 'ATTENDU ' + ' > '.join(want)}")
        if not ok:
            failures.append(f"commande {oid} : événements {got}")
    if not any(t == "catalog.events" for t, _e, _k in events):
        failures.append("aucun catalog.events")

    print()
    if failures:
        print(f"ÉCHEC : {len(failures)} problème(s)")
        for f in failures:
            print("  -", f)
        return 1
    print(f"OK : les {len(events)} messages respectent le contrat (enveloppe, payload, clés, email, event_id uniques)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
