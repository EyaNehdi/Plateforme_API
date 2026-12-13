# Market

Data platform for Market (concert tickets + merch): microservices, API gateway, React front.

## Getting started

Requirements: Docker Desktop running.

```bash
cp .env.example .env      # then put real values in .env (ask the team, never commit it)
docker compose up -d      # starts everything
```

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
docker compose up -d postgres
```

### Services connecting to it

- From a container in the compose file: host `postgres`, port `5432`
  (Spring: `jdbc:postgresql://postgres:5432/market`)
- From your PC (service started with `npm start` / IntelliJ): host `localhost`, port `5433`

Each service uses its own login (`DB_USER=inventory_svc`, ...) in its own `.env`.
