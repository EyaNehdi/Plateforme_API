-- Expérience : index sur orders.order_items(order_id), avant / après.
-- Requête mesurée : les lignes d'une commande (GET /v1/orders/{id}, appelée à chaque détail de commande).
-- Tourne dans une base jetable avec 1 million de lignes, la vraie base n'est pas touchée :
--   docker compose exec -T postgres psql -U <POSTGRES_USER> -d postgres < db/perf/explain_order_items.sql
DROP DATABASE IF EXISTS market_perf;
CREATE DATABASE market_perf;
\c market_perf
\timing off

-- même structure que db/init/02_orders.sql (sans les clés étrangères, inutiles ici)
CREATE TABLE order_items (
    id               serial PRIMARY KEY,
    order_id         integer NOT NULL,
    product_id       integer NOT NULL,
    quantity         integer NOT NULL CHECK (quantity > 0),
    unit_price_cents integer NOT NULL CHECK (unit_price_cents >= 0),
    item_type        text    NOT NULL
);
CREATE INDEX idx_order_items_product ON order_items (product_id);

-- 1 000 000 lignes pour 400 000 commandes (2 à 3 lignes par commande, comme en vrai)
INSERT INTO order_items (order_id, product_id, quantity, unit_price_cents, item_type)
SELECT 1 + (g * 0.4)::int, 1 + g % 16, 1 + g % 3, 2500 + (g % 5) * 1100,
       CASE WHEN g % 16 < 4 THEN 'TICKET' ELSE 'MERCH' END
FROM generate_series(1, 1000000) g;
ANALYZE order_items;

\echo '=== AVANT : pas d''index sur order_id'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON)
SELECT product_id, quantity, unit_price_cents, item_type FROM order_items WHERE order_id = 123456;

CREATE INDEX idx_order_items_order ON order_items (order_id);
ANALYZE order_items;

\echo '=== APRÈS : index idx_order_items_order'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON)
SELECT product_id, quantity, unit_price_cents, item_type FROM order_items WHERE order_id = 123456;

\echo '=== taille de l''index'
SELECT pg_size_pretty(pg_relation_size('idx_order_items_order')) AS index_size,
       pg_size_pretty(pg_relation_size('order_items')) AS table_size;

\c postgres
DROP DATABASE market_perf;
