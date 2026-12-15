"""Page de démo : des boutons qui jouent des visiteurs (voir shop.py) pour déclencher les alertes Spark.

    http://localhost:8090

Les commandes passent par la vraie passerelle avec le compte admin, les clics vont dans le topic
clickstream. Outil de démo local : il connaît le mot de passe admin, ne pas l'exposer.
"""
from __future__ import annotations

import json
import os
import pathlib
import random
import threading
import time
from collections import Counter, deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests
from confluent_kafka import Producer

from shop import Product, Shop

GATEWAY = os.getenv("GATEWAY_URL", "http://localhost:8000")
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:29092")
ADMIN_EMAIL = os.environ["ADMIN_EMAIL"]
ADMIN_PASSWORD = os.environ["ADMIN_PASSWORD"]
PORT = int(os.getenv("PORT", "8090"))
RUSH_PRODUCT = int(os.getenv("RUSH_PRODUCT", "3"))     # Gradins - Les Lignes Claires (340 places au seed)
BOT_PRODUCT = int(os.getenv("BOT_PRODUCT", "4"))       # Balcon - Orchestre Mistral, 35 EUR
PAGE = pathlib.Path(__file__).with_name("index.html")

log_lines: deque = deque(maxlen=150)
results: Counter = Counter()
state = {"traffic": False, "scenario": None}
lock = threading.Lock()
stop_traffic = threading.Event()


def log(message: str):
    log_lines.appendleft(f"{datetime.now():%H:%M:%S}  {message}")


# --------------------------------------------------------------------------- passerelle (vraies API)
class Gateway:
    def __init__(self):
        self.http = requests.Session()
        self.token = None

    def _login(self):
        r = self.http.post(f"{GATEWAY}/v1/auth/login", json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD}, timeout=10)
        r.raise_for_status()
        self.token = r.json()["accessToken"]

    def call(self, method: str, path: str, body=None):
        for attempt in (1, 2):                       # le jeton expire au bout de 15 min : on se reconnecte une fois
            if not self.token:
                self._login()
            r = self.http.request(method, f"{GATEWAY}{path}", json=body, timeout=15,
                                  headers={"Authorization": f"Bearer {self.token}"})
            if r.status_code == 401 and attempt == 1:
                self.token = None
                continue
            return r

    def products(self) -> list[Product]:
        q = "{ products(filter: { status: active }, limit: 100) { productId name category priceCents } }"
        data = self.call("POST", "/v1/graphql", {"query": q}).json()["data"]["products"]
        return [Product(p["productId"], p["name"], p["priceCents"], p["category"] == "Billetterie") for p in data]

    def customers(self) -> list[int]:
        return [c["id"] for c in self.call("GET", "/v1/customers").json()]

    def place_order(self, customer_id: int, items: list[dict]) -> str:
        r = self.call("POST", "/v1/orders", {"customerId": customer_id, "items": items})
        body = r.json() if r.content else {}
        if r.status_code in (200, 201):
            status = body.get("status")
        elif r.status_code == 409 and body.get("error") == "insufficient_stock":
            status = "out_of_stock"
        else:
            status = "error"
            log(f"commande refusée par l'API : HTTP {r.status_code} {body.get('message', '')}")
        results[status] += 1
        oid = body.get("id") or body.get("orderId")
        log(f"commande {oid or '-'} client {customer_id} {items} -> {status}")
        return status


gateway = Gateway()
producer = Producer({"bootstrap.servers": KAFKA_BROKERS, "enable.idempotence": True, "linger.ms": 20})


def emit(topic: str, key: str, event: dict):
    producer.produce(topic, key=key, value=json.dumps(event, ensure_ascii=False))
    producer.poll(0)


def new_shop() -> Shop:
    customers = gateway.customers()
    # le dernier client du seed joue le bot de revente : les autres sont des visiteurs normaux
    return Shop(gateway.products(), customers[:-1] or customers, emit, gateway.place_order)


# --------------------------------------------------------------------------- scénarios
def traffic():
    """Visiteurs en continu : environ la moitié achète, les autres abandonnent leur panier."""
    shop = new_shop()
    log("trafic démarré")
    while not stop_traffic.is_set():
        outcome = shop.visit(buy=random.random() < 0.5)
        if outcome == "abandoned":
            results["abandoned"] += 1
            log("panier abandonné (alerte ~4 min plus tard, tant que le trafic continue)")
        producer.flush(5)
        stop_traffic.wait(random.expovariate(0.5))     # un visiteur toutes les 2 s en moyenne
    log("trafic arrêté")


def rush():
    """Ouverture de vente : tout le monde veut le même concert jusqu'à la rupture."""
    shop = new_shop()
    ticket = next(p for p in shop.tickets if p.product_id == RUSH_PRODUCT)
    log(f"ouverture de vente : {ticket.name}")
    sold_out = 0
    for _ in range(250):
        if shop.visit(buy=True, ticket=ticket, quantity=random.choice([2, 3, 4]), with_merch=False) == "out_of_stock":
            sold_out += 1
            if sold_out >= 3:
                break
        time.sleep(0.2)
    log("ouverture de vente terminée : concert complet (alertes CONCERT_NEARLY_SOLD_OUT)")


def bot():
    """Un même client achète 6 fois 4 billets en moins de 2 minutes : revente probable."""
    shop = new_shop()
    customer = gateway.customers()[-1]
    ticket = next(p for p in shop.tickets if p.product_id == BOT_PRODUCT)
    log(f"bot de revente : client {customer}, 6 commandes de 4 billets")
    for _ in range(6):
        shop.visit(buy=True, customer_id=customer, ticket=ticket, quantity=4, with_merch=False)
        time.sleep(3)
    log("bot terminé (alerte SCALPING_SUSPECTED)")


def refusals():
    """14 paiements en quelques secondes dont la moitié au-dessus de 200 EUR : pic de refus."""
    shop = new_shop()
    ticket = next(p for p in shop.tickets if p.product_id == BOT_PRODUCT)
    if datetime.now().second > 45:                     # Spark compte par minute : on reste dans la même
        log("attente de la minute suivante...")
        time.sleep(61 - datetime.now().second)
    log("pannes de paiement : 14 commandes, une sur deux au-dessus de 200 EUR")
    for i in range(14):
        shop.visit(buy=True, ticket=ticket, quantity=7 if i % 2 else 1, with_merch=False)
        time.sleep(0.4)
    log("terminé (alerte PAYMENT_FAILURE_SPIKE)")


SCENARIOS = {"rush": rush, "bot": bot, "refusals": refusals}


def run_scenario(name: str):
    try:
        SCENARIOS[name]()
    except Exception as err:                           # la page doit rester utilisable
        log(f"erreur : {err}")
    finally:
        producer.flush(10)
        with lock:
            state["scenario"] = None


def run_traffic():
    try:
        traffic()
    except Exception as err:
        log(f"erreur : {err}")
    finally:
        producer.flush(10)
        with lock:
            state["traffic"] = False


# --------------------------------------------------------------------------- serveur web
class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str = "application/json"):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/":
            self._send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/status":
            self._send(200, json.dumps({**state, "results": results, "log": list(log_lines)}).encode())
        else:
            self._send(404, b'{"error":"not_found"}')

    def do_POST(self):
        with lock:
            if self.path == "/api/traffic/start" and not state["traffic"]:
                state["traffic"] = True
                stop_traffic.clear()
                threading.Thread(target=run_traffic, daemon=True).start()
            elif self.path == "/api/traffic/stop":
                stop_traffic.set()
            elif self.path.startswith("/api/scenario/"):
                name = self.path.rsplit("/", 1)[-1]
                if name not in SCENARIOS:
                    return self._send(404, b'{"error":"unknown_scenario"}')
                if state["scenario"]:
                    return self._send(409, b'{"error":"a scenario is already running"}')
                state["scenario"] = name
                threading.Thread(target=run_scenario, args=(name,), daemon=True).start()
        self._send(202, json.dumps(state).encode())

    def log_message(self, *args):                      # pas une ligne par requête de la page
        pass


if __name__ == "__main__":
    log(f"simulateur prêt : passerelle {GATEWAY}, Kafka {KAFKA_BROKERS}")
    print(f"simulateur sur http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
