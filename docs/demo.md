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
   Bonus: open Mailpit http://localhost:8025. The confirmation email of the paid order is there
   (lines, product names, total), sent by `notification-service` from the `order_paid` Kafka
   event. The failed order got no email.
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
   the reason for MongoDB (`docs/adr/ADR-002-mongodb-catalogue.md`).

## 4. Logistique

Bars = stock ÷ capacity per warehouse, an alert above 90 %. As **logistics**, change a
quantity and save: the bar moves. The 4 Data Lake zones and time travel are shown in part 8.

## 5. Observabilité

Leave the tab open, then:
```bash
docker compose stop payment-service
```
Within a few seconds the service is "Coupé" and the change is logged in
"Changements d'état". `docker compose start payment-service` brings it back.
`http://localhost:3001/metrics` shows the raw Prometheus metrics. Then:

1. Prometheus http://localhost:9090/alerts: while payment-service is stopped, `ServiceDown`
   goes to *firing* after about 35 s, and back to normal once it is started again.
2. Grafana http://localhost:3006 (admin / `GRAFANA_ADMIN_PASSWORD`): dashboard
   "Market — Plateforme (technique)" (req/s, p95, 5xx, circuit breakers, Kafka lag, outbox).
3. Jaeger http://localhost:16686: service `orders-service`, last trace of `POST /v1/orders`.
   One trace crosses orders → catalog → inventory → payment, with the SQL queries. The same
   `trace=<id>` is in `docker compose logs orders-service`.

## 6. Vue d'ensemble

KPIs and orders per hour come from the dashboard API (`/v1/dashboard/*`,
`contracts/dashboard.v1.yaml`), fed by Spark Streaming: the screen says "Source : flux Kafka /
Spark Streaming" and live alerts appear in "Alertes temps réel". If the dashboard API is down,
the screen falls back on `GET /v1/orders/stats` (SQL on the orders schema).

## 7. Streaming (Kafka, Spark)

1. Simulator http://localhost:8090: "Démarrer" the traffic, then the "rush" scenario ("bot" for a
   scalping alert). Kafka UI http://localhost:8085 shows the
   messages arriving in `orders.events` and `clickstream`.
2. Within about 30 s the KPIs move in "Vue d'ensemble", and a scalping or stock alert appears.
3. Spark UI http://localhost:4040 → Structured Streaming: one line per query, with input rate
   and batch duration. The Grafana panel "Spark : retard Kafka au dernier micro-batch" goes up,
   then back to 0.
4. Fault tolerance (only if time allows, it is in `kafka/docs/P3_phase2_journal.md`):
   `docker compose restart spark-streaming` during the burst. After the restart, no event is
   lost or counted twice (checkpoints in MinIO, idempotent writes).

## 8. Batch lakehouse

Do not run a full batch live (about 10 min). Show the last night's run instead:

1. Grafana "Market — Ventes temps réel (Spark)", row "Batch lakehouse (kafka/batch)": last runs (step, duration, rows), last
   quality report (rejects per rule), data catalogue.
2. MinIO console http://localhost:9001, bucket `lakehouse`: the 4 zones and `curated/rejects`.
3. Short commands (about 30 s to 2 min each):
   ```bash
   docker compose exec spark-batch bash run.sh history curated.orders      # Delta versions
   docker compose exec spark-batch bash run.sh timetravel staging.customers 0
   ```
   `staging.customers` only has `customer_id` and `customer_code`: no email after raw.

## 9. Volet 1 (backup, index, partitioning)

```bash
docker compose exec pg-backup /bin/sh /usr/local/bin/backup.sh restore-test   # ~1 s, 22 tables compared
```
Then show `docs/perf/explain_order_items.txt` (87 ms → 0.27 ms with the index) and the
partition pruning:
```bash
docker compose exec postgres psql -U postgres -d market -c \
  "EXPLAIN SELECT * FROM analytics.kpi_minute WHERE window_start >= '2026-12-01' AND window_start < '2027-01-01';"
```
Only `kpi_minute_2026_12` is read.

## If something goes wrong

- `docker compose ps`: every service should be `healthy`.
- `docker compose logs -f orders-service` (or any service).
- Restart everything without losing data: `docker compose down && docker compose up -d`.
- Never run `docker compose down -v`: it deletes every volume, including `kafka_kafka-data`
  (Kafka history) and the databases.
