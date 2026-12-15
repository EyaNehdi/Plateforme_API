const { pool } = require('../config/db');
const config = require('../config');

// Today and yesterday (Paris time) from the 1-minute windows written by Spark (kpi_minute)
async function dayTotals(db = pool) {
  const { rows } = await db.query(
    `WITH bounds AS (
       SELECT (date_trunc('day', now() AT TIME ZONE $1)) AT TIME ZONE $1 AS today
     )
     SELECT
       coalesce(sum(orders_created)  FILTER (WHERE window_start >= b.today), 0) AS orders_count,
       coalesce(sum(orders_paid)     FILTER (WHERE window_start >= b.today), 0) AS paid_count,
       coalesce(sum(revenue_cents)   FILTER (WHERE window_start >= b.today), 0) AS revenue_cents,
       coalesce(sum(payments_failed) FILTER (WHERE window_start >= b.today), 0) AS payment_failed_count,
       coalesce(sum(orders_created)  FILTER (WHERE window_start <  b.today), 0) AS y_orders_count,
       coalesce(sum(revenue_cents)   FILTER (WHERE window_start <  b.today), 0) AS y_revenue_cents,
       max(window_end) AS updated_at
     FROM analytics.kpi_minute, bounds b
     WHERE window_start >= b.today - interval '1 day'`,
    [config.timezone],
  );
  return rows[0];
}

async function byHour(db = pool) {
  const { rows } = await db.query(
    `SELECT h AS hour,
            coalesce(sum(k.orders_created), 0) AS orders,
            coalesce(sum(k.revenue_cents), 0)  AS revenue_cents
     FROM generate_series(0, 23) h
     LEFT JOIN analytics.kpi_minute k
       ON k.window_start >= (date_trunc('day', now() AT TIME ZONE $1)) AT TIME ZONE $1
      AND extract(hour FROM k.window_start AT TIME ZONE $1) = h
     GROUP BY h ORDER BY h`,
    [config.timezone],
  );
  return rows;
}

// Spark uses sliding windows: the same situation can be detected in 2 overlapping windows.
// The screen shows it once: the latest alert of each (type, entity).
async function latestAlerts(limit, db = pool) {
  const { rows } = await db.query(
    `SELECT * FROM (
       SELECT DISTINCT ON (alert_type, entity_key)
              alert_id, alert_type, severity, entity_key, window_start, metric_value, message, created_at
       FROM analytics.alerts
       ORDER BY alert_type, entity_key, created_at DESC
     ) latest
     ORDER BY created_at DESC
     LIMIT $1`,
    [limit],
  );
  return rows;
}

// Last micro-batch of each Spark query (written by kafka/streaming/progress_listener.py)
async function lastBatches(db = pool) {
  const { rows } = await db.query(
    `SELECT DISTINCT ON (query_name)
            query_name, batch_id, batch_ts, input_rows_per_sec, batch_duration_ms, kafka_lag
     FROM analytics.stream_progress
     ORDER BY query_name, batch_id DESC`,
  );
  return rows;
}

// Last run of the lakehouse batch (maintenance aside) and the end of the last complete run
async function batchStatus(db = pool) {
  const { rows } = await db.query(
    `WITH last_run AS (
       SELECT run_id FROM analytics.batch_runs
       WHERE step <> 'maintenance'
       ORDER BY started_at DESC LIMIT 1)
     SELECT
       (SELECT bool_or(status = 'failed') FROM analytics.batch_runs WHERE run_id = (SELECT run_id FROM last_run))
         AS last_run_failed,
       (SELECT max(finished_at) FROM analytics.batch_runs WHERE step = 'catalog' AND status = 'success')
         AS last_success_at`,
  );
  return rows[0];
}

module.exports = { dayTotals, byHour, latestAlerts, lastBatches, batchStatus };
