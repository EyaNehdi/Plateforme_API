-- Schema inventory (inventory-service)
-- A product is either merch (stored in a warehouse) or a seat category of a concert
-- (no physical storage, so warehouse_id stays NULL).

CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE inventory.warehouses (
    id             serial PRIMARY KEY,
    name           text    NOT NULL UNIQUE,
    capacity_units integer NOT NULL CHECK (capacity_units > 0)
);

-- product_id is given by the catalog, not generated here
CREATE TABLE inventory.stock (
    product_id   integer PRIMARY KEY,
    warehouse_id integer REFERENCES inventory.warehouses(id),
    quantity     integer     NOT NULL DEFAULT 0 CHECK (quantity >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_stock_warehouse ON inventory.stock (warehouse_id);

-- One line per (order, product): reserving twice for the same order does nothing the second time
CREATE TABLE inventory.reservations (
    id         serial PRIMARY KEY,
    order_id   integer     NOT NULL,
    product_id integer     NOT NULL REFERENCES inventory.stock(product_id),
    quantity   integer     NOT NULL CHECK (quantity > 0),
    status     text        NOT NULL DEFAULT 'reserved'
               CHECK (status IN ('reserved', 'released', 'confirmed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (order_id, product_id)
);

CREATE INDEX idx_reservations_order ON inventory.reservations (order_id);
