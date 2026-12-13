const request = require('supertest');

jest.mock('../src/config/db', () => ({
  pool: { query: jest.fn(), on: jest.fn() },
  withTransaction: jest.fn(),
}));
jest.mock('../src/repositories/paymentRepository');

const paymentRepo = require('../src/repositories/paymentRepository');
const { createApp } = require('../src/app');
const { bearer } = require('./token');

const app = createApp();
const service = bearer(['service_account'], { sub: 'svc:orders-service' });

const row = (overrides) => ({
  id: 1,
  order_id: 10,
  amount_cents: 5000,
  status: 'accepted',
  reason: null,
  created_at: new Date('2026-12-13T10:00:00Z'),
  ...overrides,
});

beforeEach(() => jest.resetAllMocks());

test('no token -> 401', async () => {
  const res = await request(app).post('/v1/payments').send({ orderId: 10, amountCents: 5000 });
  expect(res.status).toBe(401);
});

test('admin cannot record a payment -> 403 (only service_account)', async () => {
  const res = await request(app)
    .post('/v1/payments')
    .set('Authorization', bearer(['admin']))
    .send({ orderId: 10, amountCents: 5000 });
  expect(res.status).toBe(403);
});

test('admin can read payments', async () => {
  paymentRepo.list.mockResolvedValue([row()]);
  const res = await request(app).get('/v1/payments?orderId=10').set('Authorization', bearer(['admin']));
  expect(res.status).toBe(200);
  expect(res.body[0]).toMatchObject({ orderId: 10, amountCents: 5000, status: 'accepted' });
});

test('amount as a string -> 400', async () => {
  const res = await request(app)
    .post('/v1/payments')
    .set('Authorization', service)
    .send({ orderId: 10, amountCents: '50.00' });
  expect(res.status).toBe(400);
});

test('up to 200 EUR is accepted', async () => {
  paymentRepo.findByOrder.mockResolvedValue(null);
  paymentRepo.insert.mockImplementation(async (p) => row({ amount_cents: p.amountCents, status: p.status, reason: p.reason }));
  const res = await request(app).post('/v1/payments').set('Authorization', service).send({ orderId: 10, amountCents: 20000 });

  expect(res.status).toBe(201);
  expect(res.body).toMatchObject({ status: 'accepted', reason: null });
});

test('above 200 EUR is refused', async () => {
  paymentRepo.findByOrder.mockResolvedValue(null);
  paymentRepo.insert.mockImplementation(async (p) => row({ amount_cents: p.amountCents, status: p.status, reason: p.reason }));
  const res = await request(app).post('/v1/payments').set('Authorization', service).send({ orderId: 11, amountCents: 20001 });

  expect(res.status).toBe(201);
  expect(res.body).toMatchObject({ status: 'refused', reason: 'amount_over_limit' });
});

test('same order twice -> 200, nothing charged again', async () => {
  paymentRepo.findByOrder.mockResolvedValue(row());
  const res = await request(app).post('/v1/payments').set('Authorization', service).send({ orderId: 10, amountCents: 5000 });

  expect(res.status).toBe(200);
  expect(paymentRepo.insert).not.toHaveBeenCalled();
});

test('same order with another amount -> 409', async () => {
  paymentRepo.findByOrder.mockResolvedValue(row());
  const res = await request(app).post('/v1/payments').set('Authorization', service).send({ orderId: 10, amountCents: 9999 });

  expect(res.status).toBe(409);
  expect(res.body.error).toBe('payment_conflict');
});

test('two concurrent calls: the unique constraint makes the second one a replay', async () => {
  paymentRepo.findByOrder.mockResolvedValueOnce(null).mockResolvedValueOnce(row());
  paymentRepo.insert.mockRejectedValue(Object.assign(new Error('duplicate'), { code: '23505' }));
  const res = await request(app).post('/v1/payments').set('Authorization', service).send({ orderId: 10, amountCents: 5000 });

  expect(res.status).toBe(200);
  expect(res.body.id).toBe(1);
});
