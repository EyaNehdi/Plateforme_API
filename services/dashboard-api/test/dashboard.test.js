const request = require('supertest');

jest.mock('../src/config/db', () => ({ pool: { query: jest.fn(), on: jest.fn() } }));
jest.mock('../src/repositories/analyticsRepository');

const repo = require('../src/repositories/analyticsRepository');
const { pool } = require('../src/config/db');
const { createApp } = require('../src/app');
const { bearer } = require('./token');

const app = createApp();
const analyst = bearer(['analyst']);

// rows as PostgreSQL returns them (sums of bigint come back as strings)
const totals = {
  orders_count: '12',
  paid_count: '9',
  revenue_cents: '45000',
  payment_failed_count: '2',
  y_orders_count: '20',
  y_revenue_cents: '80000',
  updated_at: new Date('2026-12-15T10:31:00Z'),
};
const hours = Array.from({ length: 24 }, (_, h) => ({ hour: h, orders: h === 11 ? '12' : '0', revenue_cents: h === 11 ? '45000' : '0' }));

beforeEach(() => {
  jest.resetAllMocks();
  repo.dayTotals.mockResolvedValue(totals);
  repo.byHour.mockResolvedValue(hours);
});

describe('security', () => {
  test('no token -> 401', async () => {
    expect((await request(app).get('/v1/dashboard/summary')).status).toBe(401);
  });

  test('expired token -> 401', async () => {
    const res = await request(app).get('/v1/dashboard/summary').set('Authorization', bearer(['admin'], { expiresIn: -10 }));
    expect(res.status).toBe(401);
  });

  test('service_account cannot see the dashboard -> 403', async () => {
    const res = await request(app).get('/v1/dashboard/summary').set('Authorization', bearer(['service_account']));
    expect(res.status).toBe(403);
  });

  test.each(['admin', 'catalog_manager', 'analyst', 'logistics'])('%s can see it', async (role) => {
    expect((await request(app).get('/v1/dashboard/summary').set('Authorization', bearer([role]))).status).toBe(200);
  });

  test('health needs no token', async () => {
    pool.query.mockResolvedValue({ rows: [] });
    expect((await request(app).get('/health')).status).toBe(200);
  });
});

describe('summary', () => {
  test('figures of the day as numbers, same fields as GET /v1/orders/stats', async () => {
    const res = await request(app).get('/v1/dashboard/summary').set('Authorization', analyst);
    expect(res.body).toMatchObject({
      ordersCount: 12,
      paidCount: 9,
      revenueCents: 45000,
      averageBasketCents: 5000,
      paymentFailedCount: 2,
      yesterday: { ordersCount: 20, revenueCents: 80000 },
    });
    expect(res.body.byHour).toHaveLength(24);
    expect(res.body.byHour[11]).toEqual({ hour: 11, orders: 12, revenueCents: 45000 });
  });

  test('no paid order yet: average basket 0, not a division by zero', async () => {
    repo.dayTotals.mockResolvedValue({ ...totals, paid_count: '0', revenue_cents: '0', updated_at: null });
    const res = await request(app).get('/v1/dashboard/summary').set('Authorization', analyst);
    expect(res.body.averageBasketCents).toBe(0);
    expect(res.body.updatedAt).toBeNull();
  });
});

describe('alerts', () => {
  const row = (fields) => ({
    alert_id: 'a'.repeat(32),
    alert_type: 'CONCERT_NEARLY_SOLD_OUT',
    severity: 'critical',
    entity_key: '3',
    window_start: new Date(),
    metric_value: 0.95,
    message: 'Concert 3 rempli à 95 %',
    created_at: new Date(),
    ...fields,
  });

  test('newest first, with the product of the stock alerts', async () => {
    repo.latestAlerts.mockResolvedValue([row(), row({ alert_type: 'SCALPING_SUSPECTED', entity_key: '5', severity: 'warning' })]);
    const res = await request(app).get('/v1/dashboard/alerts?limit=5').set('Authorization', analyst);

    expect(res.status).toBe(200);
    expect(repo.latestAlerts).toHaveBeenCalledWith(5);
    expect(res.body[0]).toMatchObject({ type: 'CONCERT_NEARLY_SOLD_OUT', severity: 'critical', productId: 3 });
    expect(res.body[1]).toMatchObject({ type: 'SCALPING_SUSPECTED', entityKey: '5', productId: null });
  });

  test('default limit is 10', async () => {
    repo.latestAlerts.mockResolvedValue([]);
    await request(app).get('/v1/dashboard/alerts').set('Authorization', analyst);
    expect(repo.latestAlerts).toHaveBeenCalledWith(10);
  });

  test('limit out of the contract -> 400', async () => {
    const res = await request(app).get('/v1/dashboard/alerts?limit=500').set('Authorization', analyst);
    expect(res.status).toBe(400);
  });
});

describe('stream', () => {
  const batch = (query, lag) => ({
    query_name: query,
    batch_id: '41',
    batch_ts: new Date(),
    input_rows_per_sec: 12.5,
    batch_duration_ms: '850',
    kafka_lag: lag,
  });

  test('ok when every query keeps up with Kafka', async () => {
    repo.lastBatches.mockResolvedValue([batch('kpi_minute', '0'), batch('scalping', '12')]);
    const res = await request(app).get('/v1/dashboard/stream').set('Authorization', analyst);
    expect(res.body.status).toBe('ok');
    expect(res.body.queries[0]).toMatchObject({ query: 'kpi_minute', batchId: 41, batchDurationMs: 850, kafkaLag: 0 });
  });

  test('degraded when a query is more than 1000 messages behind', async () => {
    repo.lastBatches.mockResolvedValue([batch('kpi_minute', '0'), batch('bronze_events', '4200')]);
    const res = await request(app).get('/v1/dashboard/stream').set('Authorization', analyst);
    expect(res.body.status).toBe('degraded');
    expect(res.body.queries[1].status).toBe('degraded');
  });
});

describe('prometheus metrics', () => {
  test('/metrics exposes the last micro-batch of each Spark query', async () => {
    repo.lastBatches.mockResolvedValue([
      { query_name: 'kpi_minute', batch_id: 41, batch_ts: new Date('2026-12-15T10:00:00Z'), input_rows_per_sec: 12.5, batch_duration_ms: '850', kafka_lag: '7' },
    ]);
    const res = await request(app).get('/metrics');
    expect(res.status).toBe(200);
    expect(res.text).toMatch(/market_stream_kafka_lag\{query="kpi_minute",service="dashboard-api"\} 7/);
    expect(res.text).toMatch(/market_stream_batch_duration_seconds\{query="kpi_minute",service="dashboard-api"\} 0.85/);
    expect(res.text).toMatch(/market_stream_last_batch_timestamp_seconds\{query="kpi_minute",service="dashboard-api"\} 1797328800/);
  });

  test('/metrics exposes the state of the lakehouse batch', async () => {
    repo.lastBatches.mockResolvedValue([]);
    repo.batchStatus.mockResolvedValue({ last_run_failed: true, last_success_at: new Date('2026-12-15T02:07:00Z') });
    const res = await request(app).get('/metrics');
    expect(res.text).toMatch(/market_batch_last_run_failed\{service="dashboard-api"\} 1/);
    expect(res.text).toMatch(/market_batch_last_success_timestamp_seconds\{service="dashboard-api"\} 1797300420/);
  });

  test('/metrics still answers when the database is down', async () => {
    repo.lastBatches.mockRejectedValue(new Error('connection refused'));
    expect((await request(app).get('/metrics')).status).toBe(200);
  });
});
