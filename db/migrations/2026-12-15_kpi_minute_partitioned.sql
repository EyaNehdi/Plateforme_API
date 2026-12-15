-- Passe analytics.kpi_minute (déjà en service) en table partitionnée par mois, sans perte.
-- Les nouvelles installations l'ont déjà (db/init/21_analytics.sql).
--   docker compose exec -T postgres psql -U <POSTGRES_USER> -d market -v ON_ERROR_STOP=1 < db/migrations/2026-12-15_kpi_minute_partitioned.sql
-- Une seule transaction : Spark attend la fin (verrou) puis écrit dans la nouvelle table.
BEGIN;
SET search_path = analytics;
LOCK TABLE kpi_minute IN ACCESS EXCLUSIVE MODE;
ALTER TABLE kpi_minute RENAME TO kpi_minute_old;
ALTER TABLE kpi_minute_old RENAME CONSTRAINT kpi_minute_pkey TO kpi_minute_old_pkey;

CREATE TABLE kpi_minute (LIKE kpi_minute_old INCLUDING DEFAULTS INCLUDING CONSTRAINTS,
                         PRIMARY KEY (window_start))
    PARTITION BY RANGE (window_start);
DO $$
DECLARE m date;
BEGIN
    FOR m IN SELECT generate_series(date '2026-12-01', date '2027-12-01', interval '1 month')::date LOOP
        EXECUTE format('CREATE TABLE kpi_minute_%s PARTITION OF kpi_minute FOR VALUES FROM (%L) TO (%L)',
                       to_char(m, 'YYYY_MM'), m, (m + interval '1 month')::date);
    END LOOP;
END $$;
CREATE TABLE kpi_minute_default PARTITION OF kpi_minute DEFAULT;

INSERT INTO kpi_minute SELECT * FROM kpi_minute_old;
-- mêmes droits qu'avant (les droits par défaut du schéma couvrent les partitions créées ici)
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON kpi_minute TO analytics_writer;
GRANT SELECT ON kpi_minute TO analytics_reader;
DO $$
BEGIN
    IF (SELECT count(*) FROM kpi_minute) <> (SELECT count(*) FROM kpi_minute_old) THEN
        RAISE EXCEPTION 'copie incomplète, rien n''est changé';
    END IF;
END $$;
DROP TABLE kpi_minute_old;
COMMIT;
