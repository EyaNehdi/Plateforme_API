#!/bin/sh
# One PostgreSQL login per service, each one only sees its own schema.
# Passwords come from the root .env (never committed).
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v auth_pw="$AUTH_DB_PASSWORD" \
    -v orders_pw="$ORDERS_DB_PASSWORD" \
    -v inventory_pw="$INVENTORY_DB_PASSWORD" \
    -v payments_pw="$PAYMENTS_DB_PASSWORD" \
    -v admin_email="$ADMIN_EMAIL" \
    -v admin_pw="$ADMIN_PASSWORD" \
    -v demo_pw="$DEMO_PASSWORD" <<'EOSQL'

REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE ROLE auth_svc      LOGIN PASSWORD :'auth_pw';
CREATE ROLE orders_svc    LOGIN PASSWORD :'orders_pw';
CREATE ROLE inventory_svc LOGIN PASSWORD :'inventory_pw';
CREATE ROLE payments_svc  LOGIN PASSWORD :'payments_pw';

GRANT USAGE ON SCHEMA auth TO auth_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA auth TO auth_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA auth TO auth_svc;
ALTER ROLE auth_svc SET search_path = auth;

GRANT USAGE ON SCHEMA orders TO orders_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA orders TO orders_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA orders TO orders_svc;
ALTER ROLE orders_svc SET search_path = orders;

GRANT USAGE ON SCHEMA inventory TO inventory_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA inventory TO inventory_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA inventory TO inventory_svc;
ALTER ROLE inventory_svc SET search_path = inventory;

GRANT USAGE ON SCHEMA payments TO payments_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA payments TO payments_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA payments TO payments_svc;
ALTER ROLE payments_svc SET search_path = payments;

-- Accounts of the Market team, hashed with bcrypt ($2a$, readable by Spring's BCryptPasswordEncoder).
-- One demo account per human role so a 403 can be shown on the same call.
CREATE EXTENSION IF NOT EXISTS pgcrypto;

INSERT INTO auth.users (email, password_hash) VALUES
    (lower(:'admin_email'),        crypt(:'admin_pw', gen_salt('bf', 10))),
    ('catalog@market.local',       crypt(:'demo_pw',  gen_salt('bf', 10))),
    ('analyst@market.local',       crypt(:'demo_pw',  gen_salt('bf', 10))),
    ('logistics@market.local',     crypt(:'demo_pw',  gen_salt('bf', 10)));

INSERT INTO auth.user_roles (user_id, role_id)
SELECT u.id, r.id FROM auth.users u JOIN auth.roles r ON
       (u.email = lower(:'admin_email')    AND r.name = 'admin')
    OR (u.email = 'catalog@market.local'   AND r.name = 'catalog_manager')
    OR (u.email = 'analyst@market.local'   AND r.name = 'analyst')
    OR (u.email = 'logistics@market.local' AND r.name = 'logistics');

EOSQL
