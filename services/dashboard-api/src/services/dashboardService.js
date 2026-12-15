const repo = require('../repositories/analyticsRepository');
const config = require('../config');

const STOCK_ALERTS = ['CONCERT_NEARLY_SOLD_OUT', 'MERCH_LOW_STOCK'];

// bigint columns come back from pg as strings
const int = (value) => (value == null ? 0 : Number(value));

async function summary() {
  const [t, hours] = await Promise.all([repo.dayTotals(), repo.byHour()]);
  const paid = int(t.paid_count);
  return {
    timezone: config.timezone,
    ordersCount: int(t.orders_count),
    paidCount: paid,
    revenueCents: int(t.revenue_cents),
    averageBasketCents: paid ? Math.round(int(t.revenue_cents) / paid) : 0,
    paymentFailedCount: int(t.payment_failed_count),
    yesterday: { ordersCount: int(t.y_orders_count), revenueCents: int(t.y_revenue_cents) },
    byHour: hours.map((h) => ({ hour: int(h.hour), orders: int(h.orders), revenueCents: int(h.revenue_cents) })),
    updatedAt: t.updated_at,
  };
}

const toAlert = (row) => ({
  id: row.alert_id,
  type: row.alert_type,
  severity: row.severity,
  message: row.message,
  entityKey: row.entity_key,
  // merch alerts are keyed by sku, which is the product_id (one stock line per merch product)
  productId: STOCK_ALERTS.includes(row.alert_type) ? Number(row.entity_key) : null,
  metricValue: row.metric_value,
  windowStart: row.window_start,
  createdAt: row.created_at,
});

async function alerts(limit) {
  return (await repo.latestAlerts(limit)).map(toAlert);
}

async function stream() {
  const queries = (await repo.lastBatches()).map((r) => {
    const lag = r.kafka_lag == null ? null : Number(r.kafka_lag);
    return {
      query: r.query_name,
      status: lag !== null && lag > config.maxLag ? 'degraded' : 'ok',
      lastBatchAt: r.batch_ts,
      batchId: Number(r.batch_id),
      inputRowsPerSecond: r.input_rows_per_sec,
      batchDurationMs: r.batch_duration_ms == null ? null : Number(r.batch_duration_ms),
      kafkaLag: lag,
    };
  });
  return { status: queries.some((q) => q.status === 'degraded') ? 'degraded' : 'ok', queries };
}

module.exports = { summary, alerts, stream, toAlert };
