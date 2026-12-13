-- Schema payments (payment-service)

CREATE SCHEMA IF NOT EXISTS payments;

-- order_id points to orders.orders: no FK across services, checked by the code.
-- UNIQUE(order_id) makes the payment idempotent: one payment per order.
CREATE TABLE payments.payments (
    id           serial PRIMARY KEY,
    order_id     integer     NOT NULL UNIQUE,
    amount_cents integer     NOT NULL CHECK (amount_cents >= 0),
    status       text        NOT NULL CHECK (status IN ('accepted', 'refused')),
    reason       text,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_payments_status     ON payments.payments (status);
CREATE INDEX idx_payments_created_at ON payments.payments (created_at DESC);
