const request = require('supertest');

jest.mock('../src/config/db', () => ({
  pool: { query: jest.fn(), on: jest.fn() },
  withTransaction: jest.fn(),
}));
jest.mock('../src/repositories/orderRepository');
jest.mock('../src/events/outbox');
jest.mock('../src/clients/catalogClient');
jest.mock('../src/clients/inventoryClient');
jest.mock('../src/clients/paymentsClient');

const { withTransaction } = require('../src/config/db');
const orderRepo = require('../src/repositories/orderRepository');
const catalog = require('../src/clients/catalogClient');
const inventory = require('../src/clients/inventoryClient');
const payments = require('../src/clients/paymentsClient');
const { HttpError } = require('../src/clients/http');
const { DependencyError } = require('../src/exceptions/ApiError');
const { createApp } = require('../src/app');
const { bearer } = require('./token');

const app = createApp();
const admin = bearer(['admin']);

// small in-memory orders table behind the mocked repository
let orders;
function fakeRepository() {
  orders = new Map();
  orderRepo.customerExists.mockResolvedValue(true);
  orderRepo.findIdByIdempotencyKey.mockImplementation(async (key) => {
    for (const o of orders.values()) if (o.idempotencyKey === key) return o.id;
    return null;
  });
  orderRepo.insertOrder.mockImplementation(async ({ customerId, totalCents, idempotencyKey }) => {
    const id = orders.size + 1;
    orders.set(id, { id, customerId, totalCents, idempotencyKey, status: 'pending', items: [] });
    return id;
  });
  orderRepo.insertItem.mockImplementation(async (id, item) => orders.get(id).items.push(item));
  orderRepo.updateStatus.mockImplementation(async (id, from, to) => {
    const o = orders.get(id);
    if (![].concat(from).includes(o.status)) return false;
    o.status = to;
    return true;
  });
  orderRepo.findById.mockImplementation(async (id) => {
    const o = orders.get(id);
    return o && {
      id: o.id,
      customer_id: o.customerId,
      customer_name: 'Claire Martin',
      total_cents: o.totalCents,
      status: o.status,
      created_at: new Date(),
      items: o.items.map((i) => ({ product_id: i.productId, quantity: i.quantity, unit_price_cents: i.unitPriceCents })),
    };
  });
  withTransaction.mockImplementation((work) => work({}));
}

const products = [
  { productId: 5, name: 'T-shirt tournée', priceCents: 2500, status: 'active' },
  { productId: 1, name: 'Fosse - Zénith Paris', priceCents: 6900, status: 'active' },
  { productId: 9, name: 'Vinyle collector', priceCents: 15000, status: 'inactive' },
];

beforeEach(() => {
  jest.resetAllMocks();
  fakeRepository();
  catalog.getProducts.mockImplementation(async (ids) => products.filter((p) => ids.includes(p.productId)));
  inventory.reserve.mockResolvedValue({ status: 'reserved' });
  inventory.release.mockResolvedValue({ status: 'released' });
  inventory.confirm.mockResolvedValue({ status: 'confirmed' });
  payments.pay.mockImplementation(async (orderId, amountCents) => ({
    orderId,
    amountCents,
    status: amountCents <= 20000 ? 'accepted' : 'refused',
    reason: amountCents <= 20000 ? null : 'amount_over_limit',
  }));
});

const order = (items, auth = admin) =>
  request(app).post('/v1/orders').set('Authorization', auth).send({ customerId: 1, items });

describe('security and contract', () => {
  test('no token -> 401', async () => {
    const res = await request(app).get('/v1/orders');
    expect(res.status).toBe(401);
  });

  test('analyst cannot create an order -> 403', async () => {
    const res = await order([{ productId: 5, quantity: 1 }], bearer(['analyst']));
    expect(res.status).toBe(403);
  });

  test('analyst can read orders', async () => {
    orderRepo.list.mockResolvedValue([]);
    const res = await request(app).get('/v1/orders').set('Authorization', bearer(['analyst']));
    expect(res.status).toBe(200);
  });

  test('empty items -> 400', async () => {
    const res = await order([]);
    expect(res.status).toBe(400);
  });

  test('unitPrice sent by the client is refused by the contract -> 400', async () => {
    const res = await order([{ productId: 5, quantity: 1, unitPriceCents: 1 }]);
    expect(res.status).toBe(400);
  });
});

describe('Saga', () => {
  test('paid order: price from the catalog, stock reserved then confirmed', async () => {
    const res = await order([{ productId: 5, quantity: 2 }, { productId: 1, quantity: 1 }]);

    expect(res.status).toBe(201);
    expect(res.body).toMatchObject({ status: 'paid', totalCents: 2 * 2500 + 6900 });
    expect(res.body.items).toContainEqual({ productId: 5, quantity: 2, unitPriceCents: 2500 });
    expect(inventory.reserve).toHaveBeenCalledWith(1, [{ productId: 5, quantity: 2 }, { productId: 1, quantity: 1 }]);
    expect(payments.pay).toHaveBeenCalledWith(1, 11900);
    expect(inventory.confirm).toHaveBeenCalledWith(1);
    expect(inventory.release).not.toHaveBeenCalled();
  });

  test('payment refused: the stock is released and the order is payment_failed', async () => {
    const res = await order([{ productId: 1, quantity: 3 }]); // 207 EUR

    expect(res.status).toBe(201);
    expect(res.body.status).toBe('payment_failed');
    expect(inventory.release).toHaveBeenCalledWith(1);
    expect(inventory.confirm).not.toHaveBeenCalled();
  });

  test('not enough stock: 409, order cancelled, no payment', async () => {
    inventory.reserve.mockRejectedValue(new HttpError(409, { error: 'insufficient_stock', message: 'Not enough stock for product 1', productId: 1 }));
    const res = await order([{ productId: 1, quantity: 50 }]);

    expect(res.status).toBe(409);
    expect(res.body).toMatchObject({ error: 'insufficient_stock', productId: 1, orderId: 1 });
    expect(orders.get(1).status).toBe('cancelled');
    expect(payments.pay).not.toHaveBeenCalled();
  });

  test('inventory down: 503 with the dependency, order cancelled', async () => {
    inventory.reserve.mockRejectedValue(new DependencyError('inventory-service', 'circuit breaker open'));
    inventory.release.mockResolvedValue({ status: 'released', items: [] });
    const res = await order([{ productId: 5, quantity: 1 }]);

    expect(res.status).toBe(503);
    expect(res.body).toMatchObject({ error: 'service_unavailable', dependency: 'inventory-service' });
    expect(orders.get(1).status).toBe('cancelled');
  });

  test('no answer from payments: order stays pending with its stock (recovery job decides)', async () => {
    payments.pay.mockRejectedValue(new DependencyError('payment-service', 'timeout after 2000 ms'));
    const res = await order([{ productId: 5, quantity: 1 }]);

    expect(res.status).toBe(503);
    expect(res.body).toMatchObject({ dependency: 'payment-service', orderStatus: 'pending' });
    expect(orders.get(1).status).toBe('pending');
    expect(inventory.release).not.toHaveBeenCalled();
  });

  test('archived product: 422 and nothing is saved', async () => {
    const res = await order([{ productId: 9, quantity: 1 }]);

    expect(res.status).toBe(422);
    expect(res.body.error).toBe('product_inactive');
    expect(orderRepo.insertOrder).not.toHaveBeenCalled();
  });

  test('unknown product: 422', async () => {
    const res = await order([{ productId: 404, quantity: 1 }]);
    expect(res.status).toBe(422);
    expect(res.body.error).toBe('unknown_product');
  });

  test('same Idempotency-Key twice: one order, the second call returns it with 200', async () => {
    const send = () =>
      request(app)
        .post('/v1/orders')
        .set('Authorization', admin)
        .set('Idempotency-Key', 'checkout-1234')
        .send({ customerId: 1, items: [{ productId: 5, quantity: 1 }] });

    const first = await send();
    const second = await send();
    expect(first.status).toBe(201);
    expect(second.status).toBe(200);
    expect(second.body.id).toBe(first.body.id);
    expect(orderRepo.insertOrder).toHaveBeenCalledTimes(1);
    expect(payments.pay).toHaveBeenCalledTimes(1);
  });
});

describe('status updates', () => {
  test('paid -> preparing is allowed, pending -> delivered is not', async () => {
    await order([{ productId: 5, quantity: 1 }]);
    const ok = await request(app).patch('/v1/orders/1/status').set('Authorization', admin).send({ status: 'preparing' });
    expect(ok.status).toBe(200);
    expect(ok.body.status).toBe('preparing');

    payments.pay.mockRejectedValue(new DependencyError('payment-service', 'down'));
    await order([{ productId: 5, quantity: 1 }]);
    const ko = await request(app).patch('/v1/orders/2/status').set('Authorization', admin).send({ status: 'delivered' });
    expect(ko.status).toBe(409);
  });

  test('logistics cannot change an order status -> 403', async () => {
    const res = await request(app).patch('/v1/orders/1/status').set('Authorization', bearer(['logistics'])).send({ status: 'preparing' });
    expect(res.status).toBe(403);
  });
});

describe('GET /v1/orders/stats', () => {
  const hours = Array.from({ length: 24 }, (_, h) => ({ hour: h, orders: h === 14 ? '3' : '0', revenue_cents: h === 14 ? '15000' : '0' }));

  test('figures of the day, with the average basket of counted orders', async () => {
    orderRepo.dayStats.mockResolvedValue({
      orders_count: '4', paid_count: '3', revenue_cents: '15000', payment_failed_count: '1',
      pending_count: '0', y_orders_count: '2', y_revenue_cents: '9000', by_hour: hours,
    });
    const res = await request(app).get('/v1/orders/stats').set('Authorization', bearer(['analyst']));
    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ ordersCount: 4, paidCount: 3, revenueCents: 15000, averageBasketCents: 5000, yesterday: { ordersCount: 2 } });
    expect(res.body.byHour).toHaveLength(24);
    expect(res.body.byHour[14]).toEqual({ hour: 14, orders: 3, revenueCents: 15000 });
  });

  test('catalog_manager can see the dashboard but not the orders list', async () => {
    orderRepo.dayStats.mockResolvedValue({ orders_count: '0', paid_count: '0', revenue_cents: '0', payment_failed_count: '0', pending_count: '0', y_orders_count: '0', y_revenue_cents: '0', by_hour: [] });
    const cm = bearer(['catalog_manager']);
    expect((await request(app).get('/v1/orders/stats').set('Authorization', cm)).status).toBe(200);
    expect((await request(app).get('/v1/orders').set('Authorization', cm)).status).toBe(403);
  });
});
