# Market

Data platform for Market (concert tickets + merch): microservices, API gateway, React front.

## Getting started

Requirements: Docker Desktop running, Node 22 (only for the setup script and the tests).

```bash
node scripts/init-env.js   # creates the missing .env files / keys with random passwords
docker compose up -d       # starts everything
```

`init-env.js` never changes a value that is already there: it only adds what is missing,
so run it again after a `git pull` that adds a service. The admin login is `ADMIN_EMAIL` /
`ADMIN_PASSWORD` in the root `.env`; the demo accounts `catalog@`, `analyst@` and
`logistics@market.local` use `DEMO_PASSWORD`.

## Services

| Service | Port | Tech | Data | Contract |
|---|---|---|---|---|
| gateway | 8000 | NGINX | - | routes, JWT check, rate limit |
| auth-service | (8080, internal) | Spring Boot | PostgreSQL `auth` | `/v1/auth`, `/v1/admin` |
| orders-service | 3001 | Node / Express | PostgreSQL `orders` | `contracts/orders.v1.yaml` |
| inventory-service | 3002 | Node / Express | PostgreSQL `inventory` | `contracts/inventory.v1.yaml` |
| payment-service | 3003 | Node / Express | PostgreSQL `payments` | `contracts/payments.v1.yaml` |
| catalog-service | 3004 | Node / Apollo GraphQL | MongoDB `market.catalog` | `contracts/catalog.v1.graphql` |
| frontend | 3000 | React | - | the 5 tabs, calls the gateway only (`frontend/README.md`) |

The front and the outside world go through the gateway (`http://localhost:8000/v1/...`).
Services call each other directly (`http://inventory-service:3002`) with a service token.
Each REST service shows its contract as Swagger UI on `/docs` (e.g. http://localhost:3002/docs);
the catalog has the Apollo Sandbox on http://localhost:3004/v1/graphql (add an
`Authorization: Bearer <token>` header in the sandbox). Every service exposes `/health` and
Prometheus `/metrics`.

See `contracts/README.md` for the shared rules (errors, JWT, roles). `contracts/dashboard.v1.yaml`
is the API the front expects from the streaming part (Kafka + Spark): until it is deployed,
`/v1/dashboard/*` answers 503 and the overview uses `GET /v1/orders/stats`.

The gateway also serves `/v1/platform/health/<orders|inventory|payments|catalog>` (the
Observabilité tab). Demo steps for the jury: `docs/demo.md`.

## Creating an order (Saga)

`POST /v1/orders` (roles admin, service_account) in orders-service:

1. prices from catalog-service (GraphQL), never from the client
2. order + lines saved in one transaction, status `pending`
3. stock reserved in inventory-service
4. payment in payment-service (refused above 200 EUR)
5. paid: reservation confirmed, order `paid` / refused: stock released, order `payment_failed`

Every call to another service has a timeout, retries, a circuit breaker and a bulkhead
(`services/orders-service/src/clients/http.js`). An order whose Saga stopped halfway is
finished by a recovery job after 60 s. Reserve, release, confirm and pay are idempotent, and
`Idempotency-Key` on `POST /v1/orders` makes a retried checkout create a single order.

Failure demo: `docker compose stop inventory-service`, create orders: the first one times out,
the next ones get 503 at once (`circuit breaker open`), `GET localhost:3001/health` shows the
open circuit. `docker compose start inventory-service`: after 15 s orders work again.

## Tests

```bash
cd services/orders-service && npm install && npm test     # same for inventory, payment, catalog
```

They also run on every push (`.github/workflows/ci.yml`), with the auth-service Maven build.

## Database (PostgreSQL)

PostgreSQL runs in the `postgres` container. One database `market`, one schema per service:

| Schema      | Service           | Login         |
|-------------|-------------------|---------------|
| `auth`      | auth-service      | `auth_svc`    |
| `orders`    | orders-service    | `orders_svc`  |
| `inventory` | inventory-service | `inventory_svc` |
| `payments`  | payment-service   | `payments_svc`  |

Each login only sees its own schema (`permission denied` otherwise). There is no foreign key
between schemas: `product_id` and `order_id` are checked by the services through the APIs.

The tables are created by the scripts in `db/init/`, run in alphabetical order **only the first
time** the container starts (when its data volume is empty).

### Connect with DBeaver

New connection > PostgreSQL:

- Host `localhost`, port **5433** (5432 is left to a local PostgreSQL if you have one)
- Database `market`
- User `postgres` + `POSTGRES_PASSWORD` from `.env` to see everything,
  or a service login (e.g. `inventory_svc`) to see what that service sees

### Change the schema

1. Edit (or add) a file in `db/init/`
2. Recreate the database (this **deletes all data** in the container):

```bash
docker compose down -v
docker compose up -d
```

## Database (MongoDB, catalog)

Nothing to set up by hand. On its first start (empty `mongodata` volume) the `mongo` container
runs `db/mongo-init/01_catalog.js`, which creates:

- the `catalog_svc` login (readWrite on `market` only, password `CATALOG_DB_PASSWORD`);
- the indexes: unique `product_id`, `category`, `status`, and a text index on name + description;
- the 12 dev products, with the same `product_id` as `inventory.stock`.

Connect with MongoDB Compass: `mongodb://root:<MONGO_ROOT_PASSWORD>@localhost:27018/?authSource=admin`
(port 27018 so a local MongoDB on 27017 is not in the way). Products are created through the
GraphQL API, never by hand, so their stock line in inventory-service is created with them.
To start again from the init script: `docker compose down` then `docker volume rm plateforme_api_mongodata`.

### Run a service outside Docker

From your PC the database is `localhost:5433`, which is the default in every `.env.example`.
Node services: `npm install` then `npm run dev` in the service folder.
