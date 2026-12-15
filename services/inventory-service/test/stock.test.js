const request = require('supertest');

jest.mock('../src/config/db', () => ({
  pool: { query: jest.fn(), on: jest.fn() },
  withTransaction: jest.fn((work) => work({})),
}));
jest.mock('../src/repositories/stockRepository');
jest.mock('../src/repositories/reservationRepository');
jest.mock('../src/repositories/warehouseRepository');
jest.mock('../src/events/outbox');

const stockRepo = require('../src/repositories/stockRepository');
const reservationRepo = require('../src/repositories/reservationRepository');
const warehouseRepo = require('../src/repositories/warehouseRepository');
const { pool, withTransaction } = require('../src/config/db');
const outbox = require('../src/events/outbox');
const { createApp } = require('../src/app');
const { bearer } = require('./token');

const app = createApp();
const service = bearer(['service_account']);

// state after a movement: product 1 is a concert seat category (no warehouse), the others merch
const snapshot = (id) => ({
  product_id: id,
  warehouse_id: id === 1 ? null : 1,
  quantity: 10,
  reserved: 2,
  sold: 3,
  warehouse_capacity: id === 1 ? null : 100,
  warehouse_units: id === 1 ? null : 40,
});
const eventTypes = () => outbox.addEvent.mock.calls.map(([, topic, event]) => `${topic}/${event.event_type}`);

beforeEach(() => {
  jest.resetAllMocks();
  withTransaction.mockImplementation((work) => work({}));
  stockRepo.snapshots.mockImplementation(async (ids) => ids.map(snapshot));
});

describe('security', () => {
  test('no token -> 401', async () => {
    const res = await request(app).get('/v1/stock');
    expect(res.status).toBe(401);
    expect(res.body.error).toBe('unauthorized');
  });

  test('refresh token -> 401', async () => {
    const res = await request(app).get('/v1/stock').set('Authorization', bearer(['admin'], { type: 'refresh' }));
    expect(res.status).toBe(401);
  });

  test('expired token -> 401', async () => {
    const res = await request(app).get('/v1/stock').set('Authorization', bearer(['admin'], { expiresIn: -10 }));
    expect(res.status).toBe(401);
  });

  test('analyst cannot reserve -> 403', async () => {
    const res = await request(app)
      .post('/v1/stock/reserve')
      .set('Authorization', bearer(['analyst']))
      .send({ orderId: 1, items: [{ productId: 5, quantity: 1 }] });
    expect(res.status).toBe(403);
  });

  test('catalog_manager can read stock but not change it', async () => {
    stockRepo.list.mockResolvedValue([]);
    const read = await request(app).get('/v1/stock').set('Authorization', bearer(['catalog_manager']));
    expect(read.status).toBe(200);
    const write = await request(app)
      .put('/v1/inventory/5')
      .set('Authorization', bearer(['catalog_manager']))
      .send({ quantity: 10 });
    expect(write.status).toBe(403);
  });

  test('health needs no token', async () => {
    pool.query.mockResolvedValue({ rows: [] });
    const res = await request(app).get('/health');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
  });
});

describe('contract validation', () => {
  test('reserve without items -> 400', async () => {
    const res = await request(app).post('/v1/stock/reserve').set('Authorization', service).send({ orderId: 1 });
    expect(res.status).toBe(400);
    expect(res.body.error).toBe('bad_request');
  });

  test('negative quantity -> 400', async () => {
    const res = await request(app)
      .put('/v1/inventory/5')
      .set('Authorization', bearer(['logistics']))
      .send({ quantity: -3 });
    expect(res.status).toBe(400);
  });
});

describe('update stock', () => {
  const put = (id, quantity) =>
    request(app).put(`/v1/inventory/${id}`).set('Authorization', bearer(['logistics'])).send({ quantity });

  test('more units = merch_restocked with the added quantity', async () => {
    stockRepo.lockProducts.mockResolvedValue([{ product_id: 5, quantity: 10 }]);
    stockRepo.findByProduct.mockResolvedValue({ product_id: 5, warehouse_id: 1, quantity: 25, reserved: 0 });
    const res = await put(5, 25);

    expect(res.status).toBe(200);
    expect(eventTypes()).toEqual(['inventory.events/merch_restocked']);
    expect(outbox.addEvent.mock.calls[0][2].payload.quantity).toBe(15);
  });

  test('fewer units is a correction: no event', async () => {
    stockRepo.lockProducts.mockResolvedValue([{ product_id: 5, quantity: 10 }]);
    stockRepo.findByProduct.mockResolvedValue({ product_id: 5, warehouse_id: 1, quantity: 4, reserved: 0 });
    expect((await put(5, 4)).status).toBe(200);
    expect(outbox.addEvent).not.toHaveBeenCalled();
  });

  test('more concert seats: no event (the contract has no seats_restocked)', async () => {
    stockRepo.lockProducts.mockResolvedValue([{ product_id: 1, quantity: 10 }]);
    stockRepo.findByProduct.mockResolvedValue({ product_id: 1, warehouse_id: null, quantity: 50, reserved: 0 });
    expect((await put(1, 50)).status).toBe(200);
    expect(outbox.addEvent).not.toHaveBeenCalled();
  });

  test('unknown product -> 404', async () => {
    stockRepo.lockProducts.mockResolvedValue([]);
    expect((await put(99, 4)).status).toBe(404);
    expect(stockRepo.update).not.toHaveBeenCalled();
  });
});

describe('reserve', () => {
  test('reserves every item and returns 201', async () => {
    reservationRepo.findByOrder.mockResolvedValue([]);
    stockRepo.lockProducts.mockResolvedValue([
      { product_id: 5, quantity: 10 },
      { product_id: 6, quantity: 3 },
    ]);
    const res = await request(app)
      .post('/v1/stock/reserve')
      .set('Authorization', service)
      .send({ orderId: 7, items: [{ productId: 5, quantity: 2 }, { productId: 6, quantity: 3 }, { productId: 5, quantity: 1 }] });

    expect(res.status).toBe(201);
    expect(res.body).toEqual({ orderId: 7, status: 'reserved', items: [{ productId: 5, quantity: 3 }, { productId: 6, quantity: 3 }] });
    expect(stockRepo.addQuantity).toHaveBeenCalledWith(5, -3, expect.anything());
    expect(reservationRepo.insert).toHaveBeenCalledTimes(2);
    // one Kafka event per reserved line, in the same transaction
    expect(eventTypes()).toEqual(['inventory.events/merch_reserved', 'inventory.events/merch_reserved']);
  });

  test('not enough stock -> 409 and nothing is reserved', async () => {
    reservationRepo.findByOrder.mockResolvedValue([]);
    stockRepo.lockProducts.mockResolvedValue([
      { product_id: 5, quantity: 10 },
      { product_id: 1, quantity: 2 },
    ]);
    const res = await request(app)
      .post('/v1/stock/reserve')
      .set('Authorization', service)
      .send({ orderId: 8, items: [{ productId: 5, quantity: 1 }, { productId: 1, quantity: 5 }] });

    expect(res.status).toBe(409);
    expect(res.body).toMatchObject({ error: 'insufficient_stock', productId: 1, available: 2 });
    expect(stockRepo.addQuantity).not.toHaveBeenCalled();
    expect(outbox.addEvent).not.toHaveBeenCalled();
  });

  test('same order twice -> 200 with the first reservation', async () => {
    reservationRepo.findByOrder.mockResolvedValue([{ product_id: 5, quantity: 2, status: 'reserved' }]);
    const res = await request(app)
      .post('/v1/stock/reserve')
      .set('Authorization', service)
      .send({ orderId: 7, items: [{ productId: 5, quantity: 2 }] });

    expect(res.status).toBe(200);
    expect(res.body.items).toEqual([{ productId: 5, quantity: 2 }]);
    expect(stockRepo.lockProducts).not.toHaveBeenCalled();
  });
});

describe('release', () => {
  test('gives the reserved quantity back', async () => {
    reservationRepo.setStatus.mockResolvedValue([{ product_id: 5, quantity: 2 }]);
    reservationRepo.findByOrder.mockResolvedValue([{ product_id: 5, quantity: 2, status: 'released' }]);
    const res = await request(app).post('/v1/stock/release').set('Authorization', service).send({ orderId: 7 });

    expect(res.status).toBe(200);
    expect(res.body.status).toBe('released');
    expect(stockRepo.addQuantity).toHaveBeenCalledWith(5, 2, expect.anything());
    expect(eventTypes()).toEqual(['inventory.events/merch_released']);
  });

  test('releasing an unknown order is a no-op', async () => {
    reservationRepo.setStatus.mockResolvedValue([]);
    reservationRepo.findByOrder.mockResolvedValue([]);
    const res = await request(app).post('/v1/stock/release').set('Authorization', service).send({ orderId: 99 });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ orderId: 99, status: 'released', items: [] });
  });
});

describe('warehouses', () => {
  test('fill rate and near_saturation status above 90 %', async () => {
    warehouseRepo.listWithStock.mockResolvedValue([
      { id: 1, name: 'Paris Nord', capacity_units: 2000, stock_units: 1820 },
      { id: 2, name: 'Lyon Sud', capacity_units: 1500, stock_units: 915 },
    ]);
    const res = await request(app).get('/v1/warehouses').set('Authorization', bearer(['logistics']));

    expect(res.status).toBe(200);
    expect(res.body[0]).toMatchObject({ fillRate: 91, status: 'near_saturation' });
    expect(res.body[1]).toMatchObject({ fillRate: 61, status: 'normal' });
  });

  test('service_account cannot read warehouses (RBAC matrix)', async () => {
    const res = await request(app).get('/v1/warehouses').set('Authorization', service);
    expect(res.status).toBe(403);
  });
});

describe('delete', () => {
  test('a product never reserved can be deleted', async () => {
    stockRepo.hasReservations.mockResolvedValue(false);
    stockRepo.remove.mockResolvedValue(true);
    const res = await request(app).delete('/v1/stock/13').set('Authorization', service);
    expect(res.status).toBe(204);
  });

  test('a product with reservations cannot -> 409', async () => {
    stockRepo.hasReservations.mockResolvedValue(true);
    const res = await request(app).delete('/v1/stock/5').set('Authorization', service);
    expect(res.status).toBe(409);
    expect(stockRepo.remove).not.toHaveBeenCalled();
  });

  test('logistics cannot delete a stock line -> 403', async () => {
    const res = await request(app).delete('/v1/stock/5').set('Authorization', bearer(['logistics']));
    expect(res.status).toBe(403);
  });
});
