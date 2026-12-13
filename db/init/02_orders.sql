-- Schema orders (orders-service)

CREATE SCHEMA IF NOT EXISTS orders;

CREATE TABLE orders.customers (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    email text NOT NULL UNIQUE
);

CREATE TABLE orders.orders (
    id              serial PRIMARY KEY,
    customer_id     integer     NOT NULL REFERENCES orders.customers(id),
    status          text        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'paid', 'preparing', 'payment_failed', 'delivered', 'cancelled')),
    total_cents     integer     NOT NULL CHECK (total_cents >= 0),
    -- sent by the client so the same order posted twice is only created once
    idempotency_key text UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_customer   ON orders.orders (customer_id);
CREATE INDEX idx_orders_created_at ON orders.orders (created_at DESC);
CREATE INDEX idx_orders_status     ON orders.orders (status);

-- product_id points to the catalog (MongoDB): no FK possible, checked by the service code
CREATE TABLE orders.order_items (
    id               serial PRIMARY KEY,
    order_id         integer NOT NULL REFERENCES orders.orders(id) ON DELETE CASCADE,
    product_id       integer NOT NULL,
    quantity         integer NOT NULL CHECK (quantity > 0),
    unit_price_cents integer NOT NULL CHECK (unit_price_cents >= 0),
    UNIQUE (order_id, product_id)
);

CREATE INDEX idx_order_items_product ON orders.order_items (product_id);
