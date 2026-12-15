#!/bin/bash
# Rôles et schéma analytics (Kafka / Spark / dashboard). Exécuté UNE SEULE FOIS par l'image postgres,
# au premier démarrage du volume pgdata (docker-entrypoint-initdb.d, ordre alphabétique) :
# après 01-05 (schémas des services) et 10_service_roles.sh (un rôle par service), avant 21_analytics.sql.
#
# Les mots de passe viennent de .env (jamais en dur) et sont passés à psql par -v :
# la syntaxe :'var' les cite proprement (pas d'injection SQL).
set -e   # pas de -u : l'entrypoint "source" ce fichier et -u casserait son propre script

: "${ANALYTICS_WRITER_PASSWORD:?ANALYTICS_WRITER_PASSWORD manquant (voir .env)}"
: "${ANALYTICS_READER_PASSWORD:?ANALYTICS_READER_PASSWORD manquant (voir .env)}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v writer_pw="$ANALYTICS_WRITER_PASSWORD" -v reader_pw="$ANALYTICS_READER_PASSWORD" <<'EOSQL'
-- Spark Streaming et le batch Spark : lisent et écrivent les données d'analytics, ne créent pas de tables
CREATE ROLE analytics_writer LOGIN PASSWORD :'writer_pw';
-- API Dashboard : lecture seule
CREATE ROLE analytics_reader LOGIN PASSWORD :'reader_pw';

-- Le schéma appartient à l'administrateur : les rôles applicatifs ne peuvent pas modifier sa structure
CREATE SCHEMA analytics AUTHORIZATION CURRENT_USER;

GRANT CONNECT ON DATABASE :"DBNAME" TO analytics_writer, analytics_reader;
GRANT USAGE ON SCHEMA analytics TO analytics_writer, analytics_reader;

-- Personne d'autre que l'admin ne crée d'objets dans public
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- Le chemin de recherche évite de préfixer chaque requête par "analytics."
ALTER ROLE analytics_writer SET search_path = analytics, public;
ALTER ROLE analytics_reader SET search_path = analytics, public;
EOSQL

echo "20_analytics_roles.sh : rôles analytics_writer / analytics_reader et schéma analytics créés."
