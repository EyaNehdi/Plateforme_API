# Architecture de Market

Les schémas sont écrits en Mermaid : GitHub et VS Code les affichent directement. Les choix sont
expliqués dans les ADR (`docs/adr/`).

## 1. Vue en couches

```mermaid
flowchart LR
  subgraph Consommateurs
    FRONT[Front React :3000]
    GRAF[Grafana :3006]
    SIM[Simulateur :8090]
  end
  subgraph API["Services et API"]
    GW[NGINX :8000<br/>JWT auth_request, rate limit]
    AUTH[auth-service<br/>Spring Boot]
    ORD[orders :3001]
    INV[inventory :3002]
    PAY[payment :3003]
    CAT[catalog :3004<br/>GraphQL]
    DASH[dashboard-api :3005]
  end
  subgraph Sources["Sources (bases opérationnelles)"]
    PG[(PostgreSQL<br/>auth, orders, inventory, payments)]
    MG[(MongoDB<br/>catalogue)]
  end
  subgraph Ingestion["Ingestion et traitement"]
    K[[Kafka KRaft<br/>7 topics]]
    SS[Spark Structured Streaming]
    SB[Spark batch<br/>chaque nuit 02:00]
  end
  subgraph Stockage
    LAKE[(MinIO s3a://lakehouse<br/>Delta : raw, staging, curated, consumption)]
    AN[(PostgreSQL analytics)]
    BK[(MinIO backups)]
  end

  FRONT --> GW
  SIM --> GW
  GW --> AUTH & ORD & INV & PAY & CAT & DASH
  ORD -- Saga HTTP --> INV & PAY & CAT
  ORD & INV & PAY --> PG
  CAT --> MG
  PG -- outbox + relais --> K
  MG -- outbox + relais --> K
  K --> SS
  SS --> AN
  SS --> LAKE
  PG & MG -- lecture seule --> SB
  LAKE <--> SB
  SB --> AN
  AN --> DASH
  AN --> GRAF
  PG -- pg_dump quotidien --> BK
```

L'observabilité est transverse : Prometheus collecte les métriques de tous les services, de
NGINX, de Kafka et de Spark. Jaeger reçoit les traces OpenTelemetry des services Node, et
Grafana affiche les deux.

## 2. Flux d'une commande

```mermaid
sequenceDiagram
  participant F as Front
  participant G as NGINX
  participant O as orders
  participant C as catalog
  participant I as inventory
  participant P as payment
  participant K as Kafka
  F->>G: POST /v1/orders (JWT)
  G->>G: auth_request /_verify
  G->>O: requête + rôles
  O->>C: prix et type des produits
  O->>I: réserver le stock
  O->>P: payer
  alt paiement accepté
    O->>I: confirmer la réservation
  else paiement refusé
    O->>I: libérer le stock (compensation)
  end
  Note over O,P: chaque service écrit son événement dans son outbox,<br/>dans la même transaction que la donnée
  O-->>K: orders.events (relais)
```

## 3. Lakehouse : les 4 zones

```mermaid
flowchart LR
  SRC[(PostgreSQL, MongoDB,<br/>jours fériés data.gouv)] --> RAW
  KAFKA[[Kafka]] -- streaming --> RAW
  RAW[raw<br/>copie brute, par date d'ingestion] --> STG[staging<br/>types propres, email -> code HMAC]
  STG --> CUR[curated<br/>34 règles qualité]
  CUR --> REJ[curated/rejects]
  CUR --> CONS[consumption<br/>ventes par concert, par jour,<br/>taux d'achat de merch]
  CONS --> AN[(analytics.*)]
```

| Passage | Quand | Garde-fou |
|---|---|---|
| sources → raw | chaque nuit (batch) ; en continu pour les topics Kafka | la partition du jour est réécrite, donc pas de doublon si on relance |
| raw → staging | même exécution | l'email ne dépasse jamais raw |
| staging → curated | même exécution | les lignes rejetées vont dans `rejects`, avec la règle qui les rejette |
| curated → consumption | seulement si la barrière qualité passe | plus de 5 % de rejets sur un jeu bloquant, ou un jeu obligatoire vide : rien n'est publié |

Rapport qualité : `analytics.quality_report`. Catalogue de données : `analytics.data_catalog`.
Historique des exécutions : `analytics.batch_runs`.

## 4. Schéma des données

```mermaid
erDiagram
  AUTH_USERS ||--o{ AUTH_USER_ROLES : a
  AUTH_ROLES ||--o{ AUTH_USER_ROLES : donne
  CUSTOMERS ||--o{ ORDERS : passe
  ORDERS ||--|{ ORDER_ITEMS : contient
  WAREHOUSES ||--o{ STOCK : stocke
  STOCK ||--o{ RESERVATIONS : réserve
  ORDERS ||..o{ RESERVATIONS : "order_id (sans FK, autre service)"
  ORDERS ||..o| PAYMENTS : "order_id (sans FK, autre service)"
  ORDER_ITEMS }o..|| PRODUCT : "product_id (MongoDB)"

  CUSTOMERS {
    int id PK
    text name
    text email "pseudonymisé dès staging"
  }
  ORDERS {
    int id PK
    int customer_id FK
    text status
    int total_cents
    text idempotency_key
    timestamptz created_at
  }
  ORDER_ITEMS {
    int id PK
    int order_id FK
    int product_id
    int quantity
    int unit_price_cents
    text item_type "TICKET ou MERCH"
  }
  WAREHOUSES {
    int id PK
    text name
    int capacity_units
  }
  STOCK {
    int product_id PK
    int warehouse_id FK
    int quantity ">= 0"
  }
  RESERVATIONS {
    int id PK
    int order_id
    int product_id FK
    int quantity
    text status
  }
  PAYMENTS {
    int id PK
    int order_id UK
    int amount_cents
    text status "accepted ou refused"
  }
  PRODUCT {
    int product_id
    string name
    string category
    int price_cents
    object attributes "libres selon la catégorie"
  }
```

Chaque schéma (`orders`, `inventory`, `payments`) a aussi sa table `outbox`, et le catalogue
sa collection `outbox`. Il n'y a pas de clé étrangère entre services : chacun possède ses
données (ADR-001).

Schéma `analytics` : `kpi_minute` (partitionnée par mois), `alerts` et `stream_progress`, écrites
par le streaming ; `sales_by_concert`, `merch_attach_rate`, `daily_sales`, `quality_report`,
`data_catalog` et `batch_runs`, écrites par le batch.

## 5. API

| API | Contrat |
|---|---|
| auth | `POST /v1/auth/login`, `/v1/auth/verify` (appelé par NGINX) |
| commandes, stock, paiements, dashboard | OpenAPI 3 dans `contracts/*.v1.yaml`, validés à chaque requête |
| catalogue | GraphQL, `contracts/catalog.v1.graphql`, servi sur `/v1/graphql` |
| événements Kafka | `kafka/contracts/events` |
