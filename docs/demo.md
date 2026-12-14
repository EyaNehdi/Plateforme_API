# Demo script (soutenance)

Everything below runs on the stack started with `docker compose up -d`.
Front: http://localhost:3000. Passwords are in the root `.env` (`ADMIN_PASSWORD`, `DEMO_PASSWORD`).

| Account | Role | Tabs it sees |
|---|---|---|
| admin@market.local | admin | all 5, can create orders and edit everything |
| catalog@market.local | catalog_manager | Vue d'ensemble, Catalogue (edit), Observabilité |
| analyst@market.local | analyst | all 5, read only |
| logistics@market.local | logistics | all 5, can change stock quantities |

Before starting: open the front in one window, a terminal in another.

## 1. Authentication and roles (401 / 403)

1. Log in as **analyst**: Catalogue shows no edit buttons, Commandes has no "Nouvelle commande".
2. Same call, two roles, in the terminal (`TOKEN_A` = analyst, `TOKEN_C` = catalog manager):
   ```bash
   curl -i localhost:8000/v1/orders -H "Authorization: Bearer $TOKEN_A"   # 200
   curl -i localhost:8000/v1/orders -H "Authorization: Bearer $TOKEN_C"   # 403
   curl -i localhost:8000/v1/orders                                       # 401
   ```
   A token: `curl -s localhost:8000/v1/auth/login -H 'Content-Type: application/json' -d '{"email":"analyst@market.local","password":"..."}'`
3. `docker logs auth-service | grep -E "401|403"` shows every refusal, with user and roles.

## 2. Commandes (Saga, circuit breaker)

1. As **admin**, "Nouvelle commande": a customer, a T-shirt × 2 → **Payée**. Open it: lines and
   prices come from the catalog, not from the form.
2. New order above 200 € (e.g. Carré Or × 3) → **Paiement en échec**, "le stock a été rendu".
   Catalogue shows the stock back to where it was.
3. Circuit breaker:
   ```bash
   docker compose stop inventory-service
   ```
   Create an order: first one fails after the timeouts (503, inventory-service named in the
   message), the next ones fail at once ("circuit breaker open"). Observabilité shows
   Service Stock "Coupé" and Service Commandes "Dégradé" (open circuit).
   ```bash
   docker compose start inventory-service
   ```
   After ~15 s orders are paid again, the circuit is closed.

## 3. Catalogue (MongoDB, GraphQL, form)

1. As **catalog**, "Nouveau produit": name, category, price, an attribute (e.g. `contenance_ml` = 750),
   stock 60 in a warehouse → the card appears with its stock (stock line created in inventory).
2. "Modifier": change the price → saved.
3. Find it in GraphQL: http://localhost:3004/v1/graphql (sandbox, add the header
   `Authorization: Bearer <token>`):
   ```graphql
   { products(filter: { search: "gourde" }) { productId name priceCents attributes } }
   ```
4. "Supprimer" on a product already ordered (e.g. T-shirt) → refused, "archive it instead".
   "Archiver" works; the product disappears from "Actifs" and can no longer be ordered.
5. Show different `attributes` per category (seats: artiste, salle, date / textile: tailles…):
   the reason for MongoDB (ADR to write: `docs/adr/`).

## 4. Logistique

Bars = stock ÷ capacity per warehouse, an alert above 90 %. As **logistics**, change a
quantity and save: the bar moves. The 4 Data Lake zones and time-travel are shown by the
Kafka / Spark part.

## 5. Observabilité

Leave the tab open, then:
```bash
docker compose stop payment-service
```
Within a few seconds the service is "Coupé" and the change is logged in
"Changements d'état". `docker compose start payment-service` brings it back.
`http://localhost:3001/metrics` shows the Prometheus metrics (Grafana: to come).

## 6. Vue d'ensemble

KPIs and orders per hour are real: today they come from `GET /v1/orders/stats` (SQL on the
orders schema). When the dashboard API of the streaming part answers on `/v1/dashboard/*`
(`contracts/dashboard.v1.yaml`), the screen switches to it on its own and says "Source : flux
Kafka / Spark Streaming"; live alerts appear in "Alertes temps réel".

## If something goes wrong

- `docker compose ps`: every service should be `healthy`.
- `docker compose logs -f orders-service` (or any service).
- Start from scratch (deletes the data): `docker compose down -v && docker compose up -d`.
