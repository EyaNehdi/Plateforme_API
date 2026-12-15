#!/bin/bash
# Login lakehouse_reader : le batch Spark (kafka/batch) copie les tables des services dans la zone raw.
# Lecture seule, et seulement les tables métier : pas les outbox (événements avec emails, déjà dans Kafka),
# pas le schéma auth (mots de passe). Exécuté une seule fois, au premier démarrage du volume pgdata.
set -e   # pas de -u : l'entrypoint "source" ce fichier

: "${LAKEHOUSE_READER_PASSWORD:?LAKEHOUSE_READER_PASSWORD manquant (voir .env)}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v reader_pw="$LAKEHOUSE_READER_PASSWORD" <<'EOSQL'
CREATE ROLE lakehouse_reader LOGIN PASSWORD :'reader_pw';
GRANT CONNECT ON DATABASE :"DBNAME" TO lakehouse_reader;
GRANT USAGE ON SCHEMA orders, inventory, payments TO lakehouse_reader;
GRANT SELECT ON orders.customers, orders.orders, orders.order_items,
                inventory.stock, inventory.reservations,
                payments.payments
      TO lakehouse_reader;
-- une copie complète ne doit jamais bloquer les services : lecture seule, au plus 5 minutes
ALTER ROLE lakehouse_reader SET default_transaction_read_only = on;
ALTER ROLE lakehouse_reader SET statement_timeout = '5min';
EOSQL

echo "22_lakehouse_reader.sh : rôle lakehouse_reader créé (lecture seule des tables métier)."
