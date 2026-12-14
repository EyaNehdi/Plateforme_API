const orderRepo = require('../repositories/orderRepository');
const catalog = require('../clients/catalogClient');
const inventory = require('../clients/inventoryClient');
const payments = require('../clients/paymentsClient');
const { HttpError } = require('../clients/http');
const { withTransaction } = require('../config/db');
const { ApiError, DependencyError, notFound, conflict } = require('../exceptions/ApiError');
const { toSummary, toOrder } = require('../dto/mappers');
const logger = require('../config/logger');

async function getOrder(id) {
  const row = await orderRepo.findById(id);
  if (!row) throw notFound(`Order ${id} not found`);
  return toOrder(row);
}

async function dayStats() {
  const r = await orderRepo.dayStats();
  const paid = Number(r.paid_count);
  return {
    timezone: 'Europe/Paris',
    ordersCount: Number(r.orders_count),
    paidCount: paid,
    revenueCents: Number(r.revenue_cents),
    averageBasketCents: paid ? Math.round(Number(r.revenue_cents) / paid) : 0,
    paymentFailedCount: Number(r.payment_failed_count),
    pendingCount: Number(r.pending_count),
    yesterday: { ordersCount: Number(r.y_orders_count), revenueCents: Number(r.y_revenue_cents) },
    byHour: r.by_hour.map((h) => ({ hour: Number(h.hour), orders: Number(h.orders), revenueCents: Number(h.revenue_cents) })),
  };
}

async function listOrders(filters) {
  return (await orderRepo.list(filters)).map(toSummary);
}

async function listCustomers() {
  return orderRepo.listCustomers();
}

function mergeItems(items) {
  const byProduct = new Map();
  for (const { productId, quantity } of items) {
    byProduct.set(productId, (byProduct.get(productId) || 0) + quantity);
  }
  return [...byProduct].map(([productId, quantity]) => ({ productId, quantity }));
}

// No FK towards the catalog: the code checks that every product exists and can be ordered
async function priceItems(items) {
  const products = new Map((await catalog.getProducts(items.map((i) => i.productId))).map((p) => [p.productId, p]));
  return items.map((item) => {
    const product = products.get(item.productId);
    if (!product) throw new ApiError(422, 'unknown_product', `Product ${item.productId} does not exist`);
    if (product.status !== 'active') {
      throw new ApiError(422, 'product_inactive', `Product ${item.productId} is archived and cannot be ordered`);
    }
    return { ...item, unitPriceCents: product.priceCents };
  });
}

// Order + lines in one transaction: saved completely or not at all
async function saveOrder(customerId, lines, idempotencyKey) {
  const totalCents = lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0);
  return withTransaction(async (db) => {
    const id = await orderRepo.insertOrder({ customerId, totalCents, idempotencyKey }, db);
    for (const line of lines) await orderRepo.insertItem(id, line, db);
    return { id, totalCents };
  });
}

// Saga compensation. If inventory cannot be reached the order stays pending
// and the recovery job releases the stock later.
async function releaseStock(orderId) {
  try {
    await inventory.release(orderId);
    return true;
  } catch (err) {
    logger.error(`order ${orderId}: stock release failed (${err.message}), left pending for the recovery job`);
    return false;
  }
}

async function createOrder({ customerId, items, idempotencyKey }) {
  if (idempotencyKey) {
    const existingId = await orderRepo.findIdByIdempotencyKey(idempotencyKey);
    if (existingId) return { created: false, order: await getOrder(existingId) };
  }
  if (!(await orderRepo.customerExists(customerId))) throw notFound(`Customer ${customerId} not found`);

  const lines = await priceItems(mergeItems(items));

  let saved;
  try {
    saved = await saveOrder(customerId, lines, idempotencyKey);
  } catch (err) {
    // same Idempotency-Key sent twice at the same time
    if (err.code === '23505' && idempotencyKey) {
      return { created: false, order: await getOrder(await orderRepo.findIdByIdempotencyKey(idempotencyKey)) };
    }
    throw err;
  }
  const orderId = saved.id;
  logger.info(`order ${orderId} pending, total ${saved.totalCents} cents`);

  // 1. reserve the stock
  try {
    await inventory.reserve(orderId, lines.map(({ productId, quantity }) => ({ productId, quantity })));
  } catch (err) {
    if (err instanceof HttpError && err.status === 409) {
      await orderRepo.updateStatus(orderId, 'pending', 'cancelled');
      throw conflict('insufficient_stock', err.body?.message || 'Not enough stock', {
        orderId,
        productId: err.body?.productId,
        available: err.body?.available,
      });
    }
    if (err instanceof HttpError && err.status === 404) {
      await orderRepo.updateStatus(orderId, 'pending', 'cancelled');
      throw new ApiError(422, 'product_not_in_stock', err.body?.message || 'Product has no stock line', { orderId });
    }
    // inventory down: maybe it reserved before failing, so give it back
    if (await releaseStock(orderId)) await orderRepo.updateStatus(orderId, 'pending', 'cancelled');
    throw err;
  }

  // 2. pay
  let payment;
  try {
    payment = await payments.pay(orderId, saved.totalCents);
  } catch (err) {
    if (err instanceof HttpError) {
      // payment-service answered but refused the request itself: nothing was charged
      if (await releaseStock(orderId)) await orderRepo.updateStatus(orderId, 'pending', 'cancelled');
      throw new DependencyError('payment-service', err.message);
    }
    // no answer: the payment may have gone through. The order stays pending with its stock,
    // the recovery job asks payment-service later and finishes it either way.
    logger.warn(`order ${orderId}: payment result unknown, left pending for the recovery job`);
    err.details = { ...err.details, orderId, orderStatus: 'pending' };
    throw err;
  }

  // 3a. refused: compensation, the stock comes back
  if (payment.status !== 'accepted') {
    logger.warn(`order ${orderId} payment refused (${payment.reason}), releasing the stock`);
    if (await releaseStock(orderId)) await orderRepo.updateStatus(orderId, 'pending', 'payment_failed');
    return { created: true, order: await getOrder(orderId) };
  }

  // 3b. accepted: the reservation becomes final (if this fails, the order is paid anyway
  // and the reservation is confirmed by the recovery job... or stays reserved, which is harmless)
  await inventory.confirm(orderId).catch((err) => logger.warn(`order ${orderId}: confirm failed (${err.message})`));
  await orderRepo.updateStatus(orderId, 'pending', 'paid');
  logger.info(`order ${orderId} paid`);
  return { created: true, order: await getOrder(orderId) };
}

const NEXT_STATUS = { preparing: ['paid'], delivered: ['preparing'] };

async function updateStatus(id, status) {
  const order = await getOrder(id);
  if (!(await orderRepo.updateStatus(id, NEXT_STATUS[status], status))) {
    throw conflict('invalid_transition', `Order ${id} is ${order.status}, it cannot become ${status}`);
  }
  return getOrder(id);
}

module.exports = { createOrder, getOrder, listOrders, dayStats, listCustomers, updateStatus, mergeItems };
