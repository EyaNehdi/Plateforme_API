"""Génère les JSON Schema du contrat d'événements Kafka (contracts/events/*.schema.json).

On garde le contrat dans CE fichier Python (lisible, relu en PR) et on régénère les .json :
    python contracts/events/generate_schemas.py
Toute modification du contrat = une PR relue par P1, P2 et P3.
"""
import json
import pathlib

HERE = pathlib.Path(__file__).parent
DRAFT = "https://json-schema.org/draft/2020-12/schema"

# Briques réutilisées
CENTS = {"type": "integer", "minimum": 0}
NSTR = {"type": ["string", "null"]}
NINT = {"type": ["integer", "null"]}
# Identifiants = clés primaires (serial) des bases des services, écrits en texte : "42".
# Choix d'équipe (option a) : le contrat suit les bases, pas l'inverse.
ID = {"type": "string", "pattern": "^[1-9][0-9]*$"}
NID = {"type": ["string", "null"], "pattern": "^[1-9][0-9]*$"}

ENVELOPE = {
    "$schema": DRAFT, "$id": "envelope.schema.json", "title": "Enveloppe commune des événements Kafka",
    "type": "object", "additionalProperties": False,
    "required": ["event_id", "event_type", "event_version", "occurred_at", "source", "key", "payload"],
    "properties": {
        "event_id": {"type": "string", "format": "uuid"},            # unique : on dédoublonne dessus partout
        "event_type": {"type": "string", "pattern": "^[a-z_]+$"},
        "event_version": {"type": "integer", "minimum": 1},           # on l'incrémente si le payload change
        "occurred_at": {"type": "string", "format": "date-time"},    # ISO 8601 UTC = event time pour Spark
        "source": {"type": "string"},                                 # service qui publie
        "key": {"type": "string", "minLength": 1},                    # = clé de partition Kafka
        "payload": {"type": "object"},
    },
}

LINE = {
    "type": "object", "required": ["item_type", "product_id", "quantity", "unit_price_cents"],
    "properties": {
        "item_type": {"enum": ["TICKET", "MERCH"]},
        "product_id": ID,
        "category_code": NSTR, "sku": NSTR,
        "quantity": {"type": "integer", "minimum": 1}, "unit_price_cents": CENTS,
    },
}

# topic -> (types d'événements autorisés, schéma du payload)
TOPICS = {
    "orders.events": (
        ["order_created", "order_paid", "order_payment_failed", "order_out_of_stock", "order_cancelled"],
        {"type": "object", "required": ["order_id", "customer_id", "status", "total_cents", "ticket_qty", "merch_qty", "lines"],
         "properties": {
             "order_id": ID, "customer_id": ID,
             "customer_email": {"type": "string", "format": "email"},   # seulement dans order_created (PII)
             "status": {"enum": ["PENDING", "PAID", "PAYMENT_FAILED", "OUT_OF_STOCK", "CANCELLED", "IN_PREPARATION", "DELIVERED"]},
             "total_cents": CENTS, "ticket_qty": {"type": "integer", "minimum": 0}, "merch_qty": {"type": "integer", "minimum": 0},
             "channel": {"enum": ["web", "mobile", "box_office"]}, "failure_reason": NSTR, "card_fingerprint": NSTR,
             "lines": {"type": "array", "minItems": 1, "items": LINE}}}),
    "payments.events": (
        ["payment_authorized", "payment_refused"],
        {"type": "object", "required": ["payment_id", "order_id", "amount_cents", "status"],
         "properties": {
             "payment_id": ID, "order_id": ID, "customer_id": NID,
             "amount_cents": {"type": "integer", "minimum": 1}, "status": {"enum": ["AUTHORIZED", "REFUSED"]},
             "refusal_reason": NSTR, "card_fingerprint": NSTR}}),
    "inventory.events": (
        ["seats_reserved", "seats_sold", "seats_released", "merch_reserved", "merch_sold", "merch_released", "merch_restocked"],
        {"type": "object", "required": ["kind", "product_id", "quantity"],
         "properties": {
             "kind": {"enum": ["concert", "merch"]}, "product_id": ID,
             "category_code": NSTR, "venue_id": NSTR, "sku": NSTR, "warehouse_id": NID,
             "quantity": {"type": "integer"}, "order_id": NID,
             # instantané APRÈS mouvement : Spark n'a pas besoin de relire PostgreSQL
             "capacity": {"type": ["integer", "null"], "minimum": 0}, "sold": {"type": ["integer", "null"], "minimum": 0},
             "reserved": {"type": ["integer", "null"], "minimum": 0},
             "fill_rate": {"type": ["number", "null"], "minimum": 0, "maximum": 1},
             "sku_available": NINT, "low_stock_threshold": NINT, "warehouse_units": NINT, "warehouse_capacity": NINT},
         "allOf": [
             {"if": {"properties": {"kind": {"const": "concert"}}},
              "then": {"required": ["category_code", "venue_id", "capacity", "sold", "reserved", "fill_rate"]}},
             {"if": {"properties": {"kind": {"const": "merch"}}},
              "then": {"required": ["sku", "warehouse_id", "sku_available"]}}]}),
    "catalog.events": (
        ["product_created", "product_updated", "product_archived"],
        {"type": "object", "required": ["product_id"],
         "properties": {
             "product_id": ID, "kind": {"enum": ["concert", "merch"]}, "venue_id": {"type": "string"},
             "ticket_categories": {"type": "array"}, "variants": {"type": "array"}, "changed": {"type": "array"}}}),
    "clickstream": (
        ["page_view", "add_to_cart", "remove_from_cart", "checkout_started", "purchase"],
        {"type": "object", "required": ["session_id"],
         "properties": {
             "session_id": {"type": "string"}, "customer_id": NID, "page": NSTR, "product_id": NID,
             "category_code": NSTR, "sku": NSTR, "quantity": {"type": ["integer", "null"], "minimum": 0},
             "price_cents": {"type": ["integer", "null"], "minimum": 0}, "user_agent": NSTR}}),
    "alerts": (
        ["alert_raised"],
        {"type": "object", "required": ["alert_id", "alert_type", "severity", "entity_key", "message"],
         "properties": {
             "alert_id": {"type": "string", "pattern": "^[0-9a-f]{32}$"},
             "alert_type": {"enum": ["SCALPING_SUSPECTED", "PAYMENT_FAILURE_SPIKE", "CONCERT_NEARLY_SOLD_OUT",
                                     "MERCH_LOW_STOCK", "WAREHOUSE_SATURATION", "ABANDONED_CART"]},
             "severity": {"enum": ["info", "warning", "critical"]}, "entity_key": {"type": "string"},
             "message": {"type": "string"}, "metric_value": {"type": ["number", "null"]},
             "window_start": NSTR, "window_end": NSTR}}),
}

if __name__ == "__main__":
    # encoding explicite : sous Windows, Python écrirait en cp1252 (JSON invalide pour Node/Spark)
    (HERE / "envelope.schema.json").write_text(json.dumps(ENVELOPE, indent=2, ensure_ascii=False), encoding="utf-8")
    for topic, (types, payload) in TOPICS.items():
        schema = {"$schema": DRAFT, "$id": f"{topic}.schema.json", "title": f"Payload du topic {topic}",
                  "x-topic": topic, "x-event-types": types, **payload}
        (HERE / f"{topic}.schema.json").write_text(json.dumps(schema, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"{len(TOPICS) + 1} schémas écrits dans {HERE}")
