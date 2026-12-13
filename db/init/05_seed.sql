-- Dev data. product_id values must match the ones used in the catalog (MongoDB).
--   1-4  : concert seat categories (no warehouse)
--   5-12 : merch stored in warehouses

INSERT INTO inventory.warehouses (name, capacity_units) VALUES
    ('Entrepôt Paris Nord', 2000),
    ('Entrepôt Lyon Sud',   1500),
    ('Entrepôt Lille',      1000),
    ('Entrepôt Marseille',  1200);

INSERT INTO inventory.stock (product_id, warehouse_id, quantity) VALUES
    (1,  NULL,   12),
    (2,  NULL,    8),
    (3,  NULL,  340),
    (4,  NULL, 1500),
    (5,  1,    1000),
    (6,  1,     820),
    (7,  2,     600),
    (8,  2,     315),
    (9,  3,     500),
    (10, 3,     280),
    (11, 4,     340),
    (12, 4,     200);

INSERT INTO orders.customers (name, email) VALUES
    ('Claire Martin', 'claire.martin@example.com'),
    ('Yanis Benali',  'yanis.benali@example.com'),
    ('Sophie Durand', 'sophie.durand@example.com'),
    ('Marc Lefebvre', 'marc.lefebvre@example.com'),
    ('Inès Kaci',     'ines.kaci@example.com');
