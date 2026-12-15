-- Schéma analytics : résultats de Spark Streaming (temps réel) et du batch Spark (kafka/batch).
-- Exécuté une seule fois, après 20_analytics_roles.sh (qui crée le schéma et les rôles).
-- Règle commune : chaque table a une clé qui rend les écritures IDEMPOTENTES
-- (rejouer un micro-batch après une panne ne crée jamais de doublon).
SET search_path = analytics;

-- =====================================================================  TEMPS RÉEL (Spark)

-- KPI par minute sur orders.events : commandes créées, payées, refusées, CA (fenêtre tumbling 1 min, mode update).
-- Spark renvoie le total À JOUR de la minute : on l'upsert sur window_start (on remplace, on n'additionne pas).
CREATE TABLE kpi_minute (
    window_start      timestamptz PRIMARY KEY,
    window_end        timestamptz NOT NULL,
    orders_created    integer     NOT NULL DEFAULT 0 CHECK (orders_created >= 0),
    orders_paid       integer     NOT NULL CHECK (orders_paid >= 0),
    payments_failed   integer     NOT NULL DEFAULT 0 CHECK (payments_failed >= 0),
    revenue_cents     bigint      NOT NULL CHECK (revenue_cents >= 0),
    tickets_sold      integer     NOT NULL CHECK (tickets_sold >= 0),
    merch_units       integer     NOT NULL CHECK (merch_units >= 0),
    orders_with_merch integer     NOT NULL CHECK (orders_with_merch >= 0),
    avg_basket_cents  bigint,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    CHECK (window_end > window_start)
) PARTITION BY RANGE (window_start);
-- Une partition par mois : une requête sur une journée ne lit que son mois (partition pruning),
-- et purger un vieux mois = DROP de sa partition. La partition DEFAULT reçoit ce qui sort de la plage.
DO $$
DECLARE m date;
BEGIN
    FOR m IN SELECT generate_series(date '2026-12-01', date '2027-12-01', interval '1 month')::date LOOP
        EXECUTE format('CREATE TABLE kpi_minute_%s PARTITION OF kpi_minute FOR VALUES FROM (%L) TO (%L)',
                       to_char(m, 'YYYY_MM'), m, (m + interval '1 month')::date);
    END LOOP;
END $$;
CREATE TABLE kpi_minute_default PARTITION OF kpi_minute DEFAULT;

-- Alertes détectées par Spark. alert_id = md5(type|clé|début de fenêtre), inséré avec ON CONFLICT DO NOTHING.
CREATE TABLE alerts (
    alert_id      char(32)    PRIMARY KEY CHECK (alert_id ~ '^[0-9a-f]{32}$'),
    alert_type    text        NOT NULL CHECK (alert_type IN ('SCALPING_SUSPECTED', 'PAYMENT_FAILURE_SPIKE',
                                  'CONCERT_NEARLY_SOLD_OUT', 'MERCH_LOW_STOCK', 'WAREHOUSE_SATURATION', 'ABANDONED_CART')),
    severity      text        NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    entity_key    text        NOT NULL,          -- customer_id, product_id, sku, warehouse_id ou session_id
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL,
    metric_value  double precision,
    message       text        NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    -- Deuxième garde-fou, indépendant du calcul du hash : une seule alerte par (type, entité, fenêtre)
    CONSTRAINT alerts_unique_window UNIQUE (alert_type, entity_key, window_start)
);
CREATE INDEX alerts_created_at_idx ON alerts (created_at DESC);           -- "dernières alertes" de l'API
CREATE INDEX alerts_type_created_idx ON alerts (alert_type, created_at DESC);

-- Notification temps réel : l'API Dashboard fait LISTEN alerts et pousse chaque alerte en SSE.
-- Une ligne ignorée par ON CONFLICT DO NOTHING n'est pas insérée : le trigger ne part pas (pas de doublon).
CREATE FUNCTION notify_alert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('alerts', json_build_object(
        'alert_id', NEW.alert_id, 'alert_type', NEW.alert_type, 'severity', NEW.severity,
        'entity_key', NEW.entity_key, 'message', NEW.message, 'metric_value', NEW.metric_value,
        'window_start', NEW.window_start, 'window_end', NEW.window_end, 'created_at', NEW.created_at)::text);
    RETURN NEW;
END;
$$;
CREATE TRIGGER alerts_notify AFTER INSERT ON alerts FOR EACH ROW EXECUTE FUNCTION notify_alert();

-- Progression de chaque micro-batch (StreamingQueryListener) : débit, durée, lag Kafka.
-- Clé (query_name, batch_id) : un batch rejoué après une panne met à jour sa ligne au lieu d'en ajouter une.
CREATE TABLE stream_progress (
    query_name             text        NOT NULL,
    batch_id               bigint      NOT NULL,
    run_id                 uuid        NOT NULL,   -- change à chaque redémarrage de la requête
    batch_ts               timestamptz NOT NULL,   -- début du trigger
    num_input_rows         bigint      NOT NULL,
    input_rows_per_sec     double precision,
    processed_rows_per_sec double precision,
    batch_duration_ms      bigint,                 -- durée totale du trigger
    kafka_lag              bigint,                 -- messages restant à lire après ce batch (somme des partitions)
    watermark              timestamptz,
    state_rows             bigint,                 -- lignes gardées en état (fenêtres ouvertes)
    recorded_at            timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (query_name, batch_id)
);
CREATE INDEX stream_progress_ts_idx ON stream_progress (batch_ts DESC);

-- =====================================================================  BATCH (Spark, kafka/batch/batch_app.py)

-- Zone consumption : ventes par concert et par jour
CREATE TABLE sales_by_concert (
    sale_date     date    NOT NULL,
    product_id    text    NOT NULL,
    orders        integer NOT NULL CHECK (orders >= 0),
    tickets_sold  integer NOT NULL CHECK (tickets_sold >= 0),
    revenue_cents bigint  NOT NULL CHECK (revenue_cents >= 0),
    fill_rate     numeric(5, 4) CHECK (fill_rate BETWEEN 0 AND 1),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sale_date, product_id)
);

-- Zone consumption : part des commandes d'un concert qui contiennent du merch
CREATE TABLE merch_attach_rate (
    sale_date         date    NOT NULL,
    product_id        text    NOT NULL,          -- le concert
    orders            integer NOT NULL CHECK (orders >= 0),
    orders_with_merch integer NOT NULL CHECK (orders_with_merch >= 0),
    attach_rate       numeric(5, 4) CHECK (attach_rate BETWEEN 0 AND 1),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sale_date, product_id),
    CHECK (orders_with_merch <= orders)
);

-- Résultat des contrôles qualité de chaque exécution du batch
CREATE TABLE quality_report (
    run_id       text        NOT NULL,           -- identifiant de l'exécution du batch (batch_runs)
    dataset      text        NOT NULL,
    check_name   text        NOT NULL,           -- not_null, unique, range...
    rows_checked bigint      NOT NULL,
    rows_failed  bigint      NOT NULL,
    passed       boolean     NOT NULL,
    details      text,
    checked_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, dataset, check_name)
);

-- Catalogue de données : d'où vient chaque jeu, qui en est responsable, quand il a été mis à jour
CREATE TABLE data_catalog (
    dataset      text PRIMARY KEY,               -- ex. curated.orders
    zone         text NOT NULL CHECK (zone IN ('raw', 'staging', 'curated', 'consumption')),
    location     text NOT NULL,                  -- ex. s3a://lakehouse/curated/orders
    format       text NOT NULL,                  -- delta, parquet, postgres
    owner        text NOT NULL,
    source       text NOT NULL,                  -- topic Kafka, Mongo, autre dataset
    description  text,
    contains_pii boolean NOT NULL DEFAULT false,
    row_count    bigint,
    schema_json  jsonb,
    last_updated timestamptz NOT NULL DEFAULT now()
);

-- Zone consumption : ventes par jour, avec les jours fériés et vacances scolaires (dataset externe)
CREATE TABLE daily_sales (
    sale_date             date    PRIMARY KEY,
    orders                integer NOT NULL CHECK (orders >= 0),
    revenue_cents         bigint  NOT NULL CHECK (revenue_cents >= 0),
    tickets_sold          integer NOT NULL CHECK (tickets_sold >= 0),
    merch_units           integer NOT NULL CHECK (merch_units >= 0),
    is_public_holiday     boolean NOT NULL,
    holiday_name          text,
    school_holiday_cities text,                  -- villes de concert en vacances scolaires ce jour-là
    updated_at            timestamptz NOT NULL DEFAULT now()
);

-- Journal du batch : une ligne par étape de chaque exécution (rejouer une exécution remplace ses lignes)
CREATE TABLE batch_runs (
    run_id        text        NOT NULL,
    step          text        NOT NULL,          -- raw, staging, curated, consumption, catalog, maintenance
    status        text        NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    rows_in       bigint,
    rows_out      bigint,
    rows_rejected bigint,
    details       text,
    PRIMARY KEY (run_id, step)
);
CREATE INDEX idx_batch_runs_started ON batch_runs (started_at DESC);

-- =====================================================================  DROITS (moindre privilège)
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA analytics TO analytics_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO analytics_reader;
-- Tables créées plus tard par l'admin dans ce schéma : mêmes droits automatiquement
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO analytics_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO analytics_reader;
