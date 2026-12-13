-- Schema auth (auth-service)
-- Same tables and columns as the DBeaver version so the JPA entities keep validating.

CREATE SCHEMA IF NOT EXISTS auth;

CREATE TABLE auth.users (
    id            serial PRIMARY KEY,
    email         text        NOT NULL UNIQUE,
    password_hash text        NOT NULL,
    is_active     boolean     NOT NULL DEFAULT true,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE auth.roles (
    id          serial PRIMARY KEY,
    name        text NOT NULL UNIQUE,
    description text NOT NULL
);

CREATE TABLE auth.user_roles (
    user_id integer NOT NULL REFERENCES auth.users(id) ON DELETE CASCADE,
    role_id integer NOT NULL REFERENCES auth.roles(id),
    PRIMARY KEY (user_id, role_id)
);

-- The 5 roles of the RBAC matrix. service_account is never given to a person:
-- it is the role inside the short tokens services use to call each other.
INSERT INTO auth.roles (name, description) VALUES
    ('admin',           'Platform owner: reads and writes everything, manages users and roles'),
    ('catalog_manager', 'Catalog team: creates and edits products and prices, reads stock'),
    ('analyst',         'BI and marketing: read-only on orders, catalog, stock and KPIs'),
    ('logistics',       'Logistics team: reads orders, reads and updates stock and warehouses'),
    ('service_account', 'Technical role carried by service-to-service tokens');
