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

-- 25 more customers: enough different buyers for the demo traffic (kafka/simulator),
-- so that normal shoppers do not look like a resale bot (alert SCALPING_SUSPECTED)
INSERT INTO orders.customers (name, email) VALUES
    ('Lina Bernard', 'lina.bernard@example.com'),
    ('Hugo Haddad', 'hugo.haddad@example.com'),
    ('Noah Petit', 'noah.petit@example.com'),
    ('Sarah Moreau', 'sarah.moreau@example.com'),
    ('Adam Laurent', 'adam.laurent@example.com'),
    ('Chloé Garcia', 'chloe.garcia@example.com'),
    ('Manon Nguyen', 'manon.nguyen@example.com'),
    ('Rayan Roux', 'rayan.roux@example.com'),
    ('Jade Diallo', 'jade.diallo@example.com'),
    ('Karim Fontaine', 'karim.fontaine@example.com'),
    ('Emma Mercier', 'emma.mercier@example.com'),
    ('Lucas Bouaziz', 'lucas.bouaziz@example.com'),
    ('Léa Lambert', 'lea.lambert@example.com'),
    ('Mehdi Faure', 'mehdi.faure@example.com'),
    ('Camille Rousseau', 'camille.rousseau@example.com'),
    ('Thomas Girard', 'thomas.girard@example.com'),
    ('Nora Benhamou', 'nora.benhamou@example.com'),
    ('Julien Chevalier', 'julien.chevalier@example.com'),
    ('Amira Leroy', 'amira.leroy@example.com'),
    ('Louis Morel', 'louis.morel@example.com'),
    ('Zoé Simon', 'zoe.simon@example.com'),
    ('Samir Mansouri', 'samir.mansouri@example.com'),
    ('Elsa Blanc', 'elsa.blanc@example.com'),
    ('Bilal Guerin', 'bilal.guerin@example.com'),
    ('Anaïs Henry', 'anais.henry@example.com');
