"""Faux producteur : publie dans Kafka EXACTEMENT les événements que publieront les services.

Il simule la Saga de commande (Commandes -> Stock -> Paiement) en mémoire, avec des jauges
et des stocks cohérents avec les données de démo de l'équipe (db/init/05_seed.sql et
db/mongo-init/01_catalog.js : mêmes product_id, prix, entrepôts et quantités). Il permet à P3 de développer tout le pipeline
Kafka -> Spark -> Lakehouse -> Airflow sans attendre les services de P1/P2.

Le jour où les vrais services publient, on arrête ce script : rien d'autre ne change,
car les événements respectent le même contrat (contracts/events/*.schema.json).

Exemples :
  python mock_producer.py --scenario normal --orders 500
  python mock_producer.py --scenario onsale --duration 180 --rate 10
  python mock_producer.py --scenario refusals --orders 100
  python mock_producer.py --scenario abandon --duration 120 --late 20
  python mock_producer.py --scenario normal --orders 20 --dry-run     # affiche au lieu de publier
"""
from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

# --------------------------------------------------------------------------- données de démo
# Identifiants = clés primaires des bases des services, en texte (contrat : "42").
# Billetterie : chaque catégorie de places est un produit (product_id 1 à 4, sans entrepôt).
#   product_id -> salle, code de catégorie, prix (centimes), places (= quantité du seed)
CONCERTS = {
    "1": {"venue_id": "zenith-paris", "category_code": "FOSSE", "price": 6900, "capacity": 12},
    "2": {"venue_id": "zenith-paris", "category_code": "CARRE_OR", "price": 9900, "capacity": 8},
    "3": {"venue_id": "halle-tony-garnier", "category_code": "GRADINS", "price": 4500, "capacity": 340},  # démo onsale
    "4": {"venue_id": "zenith-lille", "category_code": "BALCON", "price": 3500, "capacity": 1500},
}
# Les catégories 1 et 2 n'ont que 20 places : on les tire moins souvent, sinon tout finit en rupture
CONCERT_WEIGHTS = {"1": 1, "2": 1, "3": 3, "4": 5}
# Merch : un produit = une seule référence (sku = product_id, le catalogue n'a pas de variantes en stock).
#   product_id -> prix, entrepôt, stock initial, seuil de stock bas. Le produit 12 est archivé : jamais vendu.
MERCH = {
    "5": {"price": 2500, "warehouse_id": "1", "stock": 1000, "threshold": 50},
    "6": {"price": 5500, "warehouse_id": "1", "stock": 820, "threshold": 50},
    "7": {"price": 1900, "warehouse_id": "2", "stock": 600, "threshold": 50},
    "8": {"price": 900, "warehouse_id": "2", "stock": 315, "threshold": 300},   # édition limitée : démo "MERCH_LOW_STOCK"
    "9": {"price": 3000, "warehouse_id": "3", "stock": 500, "threshold": 50},
    "10": {"price": 1500, "warehouse_id": "3", "stock": 280, "threshold": 50},
    "11": {"price": 1200, "warehouse_id": "4", "stock": 340, "threshold": 50},
}
WAREHOUSE_CAPACITY = {"1": 2000, "2": 1500, "3": 1000, "4": 1200}
# Les identifiants du mock commencent à 100001 : on les distingue d'un coup d'œil des vraies lignes en base
MOCK_ID_START = 100001

FIRST = ["Lina", "Hugo", "Inès", "Noah", "Sarah", "Adam", "Chloé", "Yanis", "Manon", "Rayan", "Jade", "Karim", "Emma", "Lucas"]
LAST = ["Martin", "Bernard", "Haddad", "Petit", "Durand", "Benali", "Moreau", "Laurent", "Garcia", "Nguyen", "Roux", "Diallo"]
BOT_EMAIL = "revente.bot@example.com"
BOT_CARD = "B0TCARD000000001"


# --------------------------------------------------------------------------- état simulé (= bases de P1)
@dataclass
class World:
    """Jauges et stocks en mémoire : ce que le service Stock garderait dans PostgreSQL."""
    seats: dict = field(default_factory=dict)   # product_id -> {"capacity","sold","reserved"}
    stock: dict = field(default_factory=dict)   # sku -> {"product_id","warehouse_id","quantity","reserved","threshold"}
    holds: dict = field(default_factory=dict)   # order_id -> lignes réservées
    customers: dict = field(default_factory=dict)  # email -> customer_id (le service Commandes fait un upsert)
    next_id: Counter = field(default_factory=Counter)  # compteurs = les séquences serial des bases

    @classmethod
    def demo(cls) -> "World":
        w = cls()
        for pid, c in CONCERTS.items():
            w.seats[pid] = {"capacity": c["capacity"], "sold": 0, "reserved": 0}
        for pid, m in MERCH.items():
            w.stock[pid] = {"product_id": pid, "warehouse_id": m["warehouse_id"], "quantity": m["stock"],
                            "reserved": 0, "threshold": m["threshold"]}
        return w

    def new_id(self, sequence: str) -> str:
        """Prochaine valeur d'une séquence (orders, payments, customers), en texte comme dans le contrat."""
        value = MOCK_ID_START + self.next_id[sequence]
        self.next_id[sequence] += 1
        return str(value)

    def customer_for(self, email: str) -> str:
        """customer_id stable par email (le service Commandes fait un upsert sur l'email)."""
        if email not in self.customers:
            self.customers[email] = self.new_id("customers")
        return self.customers[email]

    # -- instantanés publiés dans inventory.events (contrat : état APRÈS mouvement)
    def concert_snapshot(self, product_id: str) -> dict:
        s = self.seats[product_id]
        cap, sold, reserved = s["capacity"], s["sold"], s["reserved"]
        return {"capacity": cap, "sold": sold, "reserved": reserved, "fill_rate": round((sold + reserved) / cap, 4)}

    def merch_snapshot(self, sku: str) -> dict:
        s = self.stock[sku]
        wh = s["warehouse_id"]
        units = sum(x["quantity"] for x in self.stock.values() if x["warehouse_id"] == wh)
        cap = WAREHOUSE_CAPACITY[wh]
        return {"sku_available": s["quantity"] - s["reserved"], "low_stock_threshold": s["threshold"],
                "warehouse_units": units, "warehouse_capacity": cap, "fill_rate": round(min(units / cap, 1.0), 4)}

    # -- opérations de la Saga
    def reserve(self, order_id: str, lines: list[dict]) -> bool:
        """Tout ou rien, comme la transaction du service Stock."""
        for l in lines:
            if l["item_type"] == "TICKET":
                s = self.seats[l["product_id"]]
                if s["capacity"] - s["sold"] - s["reserved"] < l["quantity"]:
                    return False
            else:
                s = self.stock[l["sku"]]
                if s["quantity"] - s["reserved"] < l["quantity"]:
                    return False
        for l in lines:
            target = self.seats[l["product_id"]] if l["item_type"] == "TICKET" else self.stock[l["sku"]]
            target["reserved"] += l["quantity"]
        self.holds[order_id] = lines
        return True

    def commit(self, order_id: str):
        for l in self.holds.pop(order_id):
            if l["item_type"] == "TICKET":
                s = self.seats[l["product_id"]]
                s["reserved"] -= l["quantity"]
                s["sold"] += l["quantity"]
            else:
                s = self.stock[l["sku"]]
                s["reserved"] -= l["quantity"]
                s["quantity"] -= l["quantity"]  # le merch vendu sort du stock

    def release(self, order_id: str):
        for l in self.holds.pop(order_id):
            target = self.seats[l["product_id"]] if l["item_type"] == "TICKET" else self.stock[l["sku"]]
            target["reserved"] -= l["quantity"]


# --------------------------------------------------------------------------- publication
class Emitter:
    """Ajoute l'enveloppe commune et publie (Kafka, ou une liste pour les tests / --dry-run)."""

    def __init__(self, producer=None, late_ratio: float = 0.0, rng: random.Random | None = None, sink: list | None = None):
        self.producer = producer
        self.late_ratio = late_ratio
        self.rng = rng or random.Random()
        self.sink = sink
        self.counts: Counter = Counter()

    def __call__(self, topic: str, key: str, event_type: str, payload: dict, source: str):
        occurred = datetime.now(timezone.utc)
        if self.late_ratio and self.rng.random() < self.late_ratio:
            occurred -= timedelta(seconds=self.rng.randint(20, 180))  # événement en retard : teste le watermark
        event = {
            "event_id": str(uuid.uuid4()), "event_type": event_type, "event_version": 1,
            "occurred_at": occurred.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "source": source, "key": key, "payload": payload,
        }
        self.counts[(topic, event_type)] += 1
        if self.sink is not None:
            self.sink.append((topic, event))
        if self.producer is not None:
            self.producer.produce(topic, key=key, value=json.dumps(event))
            self.producer.poll(0)
        return event


# --------------------------------------------------------------------------- la Saga (= orders-service)
def summary(order: dict, lines: list[dict], status: str, **extra) -> dict:
    return {
        "order_id": order["order_id"], "customer_id": order["customer_id"], "status": status,
        "total_cents": order["total_cents"],
        "ticket_qty": sum(l["quantity"] for l in lines if l["item_type"] == "TICKET"),
        "merch_qty": sum(l["quantity"] for l in lines if l["item_type"] == "MERCH"),
        "channel": order["channel"], "lines": lines, **extra,
    }


def emit_stock(world: World, emit: Emitter, event_type: str, line: dict, order_id: str):
    if line["item_type"] == "TICKET":
        pid = line["product_id"]
        payload = {"kind": "concert", "product_id": pid, "category_code": line["category_code"],
                   "venue_id": CONCERTS[pid]["venue_id"], "quantity": line["quantity"], "order_id": order_id,
                   **world.concert_snapshot(pid)}
        emit("inventory.events", pid, event_type, payload, "inventory-service")
    else:
        sku = line["sku"]
        wh = world.stock[sku]["warehouse_id"]
        payload = {"kind": "merch", "product_id": line["product_id"], "sku": sku, "warehouse_id": wh,
                   "quantity": line["quantity"], "order_id": order_id, **world.merch_snapshot(sku)}
        emit("inventory.events", wh, event_type, payload, "inventory-service")


def place_order(world: World, emit: Emitter, *, email: str, lines: list[dict], card: str, channel: str,
                refuse_above: int, failure_rate: float, rng: random.Random) -> str:
    """Rejoue la Saga et publie ses événements dans le même ordre que les services. Renvoie le statut final."""
    priced = []
    for l in lines:
        if l["item_type"] == "TICKET":
            priced.append({**l, "sku": None, "unit_price_cents": CONCERTS[l["product_id"]]["price"]})
        else:
            priced.append({**l, "category_code": None, "unit_price_cents": MERCH[l["product_id"]]["price"]})
    order = {"order_id": world.new_id("orders"), "customer_id": world.customer_for(email), "channel": channel,
             "total_cents": sum(l["quantity"] * l["unit_price_cents"] for l in priced)}

    # 1. commande créée (seul événement qui porte l'email : il sera pseudonymisé en staging)
    emit("orders.events", order["order_id"], "order_created",
         summary(order, priced, "PENDING", customer_email=email, card_fingerprint=card), "orders-service")

    # 2. réservation du stock
    if not world.reserve(order["order_id"], priced):
        emit("orders.events", order["order_id"], "order_out_of_stock",
             summary(order, priced, "OUT_OF_STOCK", failure_reason="stock insuffisant"), "orders-service")
        return "OUT_OF_STOCK"
    for l in priced:
        emit_stock(world, emit, "seats_reserved" if l["item_type"] == "TICKET" else "merch_reserved", l, order["order_id"])

    # 3. paiement
    refused_reason = None
    if order["total_cents"] > refuse_above:
        refused_reason = "amount_above_limit"
    elif rng.random() < failure_rate:
        refused_reason = "issuer_declined"
    payment = {"payment_id": world.new_id("payments"), "order_id": order["order_id"], "customer_id": order["customer_id"],
               "amount_cents": order["total_cents"], "status": "REFUSED" if refused_reason else "AUTHORIZED",
               "refusal_reason": refused_reason, "card_fingerprint": card}
    emit("payments.events", order["order_id"], "payment_refused" if refused_reason else "payment_authorized",
         payment, "payment-service")

    # 4a. compensation (Saga) : on rend le stock
    if refused_reason:
        world.release(order["order_id"])
        for l in priced:
            emit_stock(world, emit, "seats_released" if l["item_type"] == "TICKET" else "merch_released", l, order["order_id"])
        emit("orders.events", order["order_id"], "order_payment_failed",
             summary(order, priced, "PAYMENT_FAILED", failure_reason=refused_reason, card_fingerprint=card), "orders-service")
        return "PAYMENT_FAILED"

    # 4b. confirmation
    world.commit(order["order_id"])
    for l in priced:
        emit_stock(world, emit, "seats_sold" if l["item_type"] == "TICKET" else "merch_sold", l, order["order_id"])
    emit("orders.events", order["order_id"], "order_paid", summary(order, priced, "PAID"), "orders-service")
    return "PAID"


# --------------------------------------------------------------------------- un visiteur
ONSALE_PRODUCT = "3"   # 340 places : la mise en vente les épuise (démo "quasi complet" puis rupture)
BUY_PROBABILITY = {"normal": 0.6, "onsale": 0.95, "refusals": 1.0, "abandon": 0.15}


def click(emit: Emitter, event_type: str, session_id: str, customer_id: str | None, **payload):
    emit("clickstream", session_id, event_type,
         {"session_id": session_id, "customer_id": customer_id, "user_agent": "mock/1.0", **payload}, "storefront")


def visit(world: World, emit: Emitter, scenario: str, rng: random.Random, refuse_above: int, failure_rate: float) -> str:
    """Une session : clics, panier, puis commande (ou abandon). Renvoie le résultat."""
    session_id = str(uuid.uuid4())
    bot = scenario == "onsale" and rng.random() < 0.25
    if bot:
        email = BOT_EMAIL
    else:
        f, l = rng.choice(FIRST), rng.choice(LAST)
        email = f"{f}.{l}.{rng.randint(1000, 9999)}@example.com".lower().replace("è", "e").replace("é", "e")
    customer_id = world.customer_for(email)

    pid = ONSALE_PRODUCT if scenario == "onsale" else rng.choices(list(CONCERT_WEIGHTS), list(CONCERT_WEIGHTS.values()))[0]
    cat = CONCERTS[pid]["category_code"]
    price = CONCERTS[pid]["price"]
    click(emit, "page_view", session_id, customer_id, page=f"/catalog/{pid}", product_id=pid)

    qty = 4 if bot else (10 if scenario == "refusals" else rng.choice([1, 1, 2, 2, 3]))
    lines = [{"item_type": "TICKET", "product_id": pid, "category_code": cat, "quantity": qty}]
    click(emit, "add_to_cart", session_id, customer_id, product_id=pid, category_code=cat, quantity=qty, price_cents=price)

    if rng.random() < 0.35:
        mid = rng.choice(list(MERCH))
        sku = mid
        lines.append({"item_type": "MERCH", "product_id": mid, "sku": sku, "quantity": 1})
        click(emit, "add_to_cart", session_id, customer_id, product_id=mid, sku=sku, quantity=1, price_cents=MERCH[mid]["price"])

    if not bot and rng.random() > BUY_PROBABILITY[scenario]:
        return "ABANDONED"  # Spark le détectera à la fermeture de la session

    click(emit, "checkout_started", session_id, customer_id)
    card = BOT_CARD if bot else "".join(rng.choices("0123456789ABCDEF", k=16))
    status = place_order(world, emit, email=email, lines=lines, card=card, channel=rng.choice(["web", "web", "mobile"]),
                         refuse_above=refuse_above, failure_rate=failure_rate, rng=rng)
    if status == "PAID":
        click(emit, "purchase", session_id, customer_id, product_id=pid, quantity=qty)
    return status


# --------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", default="normal", choices=list(BUY_PROBABILITY))
    ap.add_argument("--orders", type=int, default=None, help="nombre de visites puis arrêt (prioritaire sur --duration)")
    ap.add_argument("--duration", type=int, default=120, help="durée en secondes")
    ap.add_argument("--rate", type=float, default=None, help="visites par seconde (défaut selon le scénario)")
    ap.add_argument("--late", type=float, default=0, help="pourcentage d'événements en retard (0-100)")
    ap.add_argument("--refuse-above", type=int, default=40000, help="seuil de refus du paiement en centimes")
    ap.add_argument("--failure-rate", type=float, default=0.05, help="probabilité d'échec aléatoire du paiement")
    ap.add_argument("--bootstrap", default="localhost:29092", help="kafka:9092 depuis un conteneur")
    ap.add_argument("--seed", type=int, default=None, help="graine aléatoire (rejouer exactement le même flux)")
    ap.add_argument("--dry-run", action="store_true", help="affiche les événements au lieu de les publier")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    rate = args.rate or {"onsale": 10, "refusals": 2}.get(args.scenario, 2)
    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer  # import ici : --dry-run marche sans la lib
        producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "acks": "all",
                             "linger.ms": 20, "compression.type": "gzip"})
    sink = [] if args.dry_run else None
    emit = Emitter(producer, late_ratio=args.late / 100, rng=rng, sink=sink)
    world = World.demo()
    results: Counter = Counter()

    print(f"scénario={args.scenario} débit={rate}/s retard={args.late}% -> {'stdout' if args.dry_run else args.bootstrap}")
    end = time.time() + args.duration
    n = 0
    while (args.orders is not None and n < args.orders) or (args.orders is None and time.time() < end):
        results[visit(world, emit, args.scenario, rng, args.refuse_above, args.failure_rate)] += 1
        n += 1
        if args.dry_run:
            for topic, ev in sink:
                print(topic, json.dumps(ev, ensure_ascii=False))
            sink.clear()
        else:
            time.sleep(rng.expovariate(rate))
        if n % 50 == 0:
            print(f"{n} visites {dict(results)} | produit {ONSALE_PRODUCT} "
                  f"{world.concert_snapshot(ONSALE_PRODUCT)['fill_rate']:.0%}")

    if producer is not None:
        producer.flush(15)
    print("terminé :", dict(results))
    print("événements publiés :", {f"{t}/{e}": c for (t, e), c in sorted(emit.counts.items())})


if __name__ == "__main__":
    main()
