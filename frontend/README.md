# Market — front

React back-office with the 5 tabs of the brief. It only talks to the gateway
(`http://localhost:8000/v1`); each tab is shown to the roles that can read its data.

| Tab | Data | Roles |
|---|---|---|
| Vue d'ensemble | `/v1/dashboard/*` (Kafka + Spark), else `/v1/orders/stats` + `/v1/stock` | admin, catalog_manager, analyst, logistics |
| Commandes | `/v1/orders`, `/v1/customers` | admin, analyst, logistics (create: admin) |
| Catalogue | GraphQL `/v1/graphql` + `/v1/stock` | all (edit: admin, catalog_manager) |
| Logistique | `/v1/warehouses`, `/v1/stock`, `PUT /v1/inventory/{id}` | admin, analyst, logistics (edit: admin, logistics) |
| Observabilité | `/v1/platform/health/<service>` | admin, catalog_manager, analyst, logistics |

```bash
npm install
npm start          # http://localhost:3000, the stack must be running (docker compose up -d)
npm run lint
```

In docker-compose the front is built and served by nginx on port 3000.
