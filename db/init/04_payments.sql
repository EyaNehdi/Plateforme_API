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

-- Transactional outbox: the events for Kafka are written in the SAME transaction as the data,
-- then sent by the relay of payment-service (src/events/relay.js). Data and event are saved together or not at all.
CREATE TABLE payments.outbox (
    id           bigserial PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,   -- same event_id if the relay sends it twice: Spark drops the copy
    topic        text        NOT NULL,
    event_key    text        NOT NULL,          -- Kafka partition key
    event        jsonb       NOT NULL,          -- envelope of kafka/contracts/events
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz                    -- NULL = still to send
);

CREATE INDEX idx_payments_outbox_pending ON payments.outbox (id) WHERE published_at IS NULL;
