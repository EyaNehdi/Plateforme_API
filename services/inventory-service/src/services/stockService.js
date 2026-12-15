const stockRepo = require('../repositories/stockRepository');
const reservationRepo = require('../repositories/reservationRepository');
const warehouseRepo = require('../repositories/warehouseRepository');
const { withTransaction } = require('../config/db');
const { ApiError, notFound, conflict } = require('../exceptions/ApiError');
const { toStock, toReservation, toWarehouse } = require('../dto/mappers');
const logger = require('../config/logger');
const outbox = require('../events/outbox');
const { stockEvent, TOPIC } = require('../events/inventoryEvents');

// Writes one Kafka event per movement in the outbox, inside the transaction of the movement
async function addStockEvents(db, action, lines, orderId) {
  if (lines.length === 0) return;
  const snaps = new Map((await stockRepo.snapshots(lines.map((l) => l.productId), db)).map((s) => [s.product_id, s]));
  for (const line of lines) {
    const event = stockEvent(action, line, snaps.get(line.productId), orderId);
    if (event) await outbox.addEvent(db, TOPIC, event);
  }
}

const toLines = (rows) => rows.map((r) => ({ productId: r.product_id, quantity: r.quantity }));

async function listStock(filters) {
  return (await stockRepo.list(filters)).map(toStock);
}

async function getStock(productId) {
  const row = await stockRepo.findByProduct(productId);
  if (!row) throw notFound(`No stock for product ${productId}`);
  return toStock(row);
}

async function checkWarehouse(warehouseId) {
  if (warehouseId != null && !(await stockRepo.warehouseExists(warehouseId))) {
    throw new ApiError(422, 'unknown_warehouse', `Warehouse ${warehouseId} does not exist`);
  }
}

async function createStock(input) {
  await checkWarehouse(input.warehouseId);
  try {
    await stockRepo.insert(input);
  } catch (err) {
    if (err.code === '23505') throw conflict('already_exists', `Product ${input.productId} already has stock`);
    throw err;
  }
  return getStock(input.productId);
}

async function updateStock(productId, input) {
  await checkWarehouse(input.warehouseId);
  await withTransaction(async (db) => {
    const [before] = await stockRepo.lockProducts([productId], db);
    if (!before) throw notFound(`No stock for product ${productId}`);
    await stockRepo.update(productId, input, db);
    // more units in stock = a restock (merch_restocked); a decrease is a correction, not an event
    const added = input.quantity - before.quantity;
    if (added > 0) await addStockEvents(db, 'restocked', [{ productId, quantity: added }], null);
  });
  return getStock(productId);
}

// The same product twice in an order counts as one line
function mergeItems(items) {
  const byProduct = new Map();
  for (const { productId, quantity } of items) {
    byProduct.set(productId, (byProduct.get(productId) || 0) + quantity);
  }
  return [...byProduct].map(([productId, quantity]) => ({ productId, quantity }));
}

async function deleteStock(productId) {
  if (await stockRepo.hasReservations(productId)) {
    throw conflict('has_reservations', `Product ${productId} was ordered, archive it instead`);
  }
  if (!(await stockRepo.remove(productId))) throw notFound(`No stock for product ${productId}`);
  logger.info(`stock line of product ${productId} deleted`);
}

async function reserve(orderId, items) {
  const wanted = mergeItems(items);
  return withTransaction(async (db) => {
    await reservationRepo.lockOrder(orderId, db);

    // replay of a call already done: nothing is reserved twice
    const existing = await reservationRepo.findByOrder(orderId, db);
    if (existing.length > 0) return { created: false, reservation: toReservation(orderId, existing) };

    const rows = await stockRepo.lockProducts(wanted.map((i) => i.productId), db);
    const available = new Map(rows.map((r) => [r.product_id, r.quantity]));
    for (const item of wanted) {
      if (!available.has(item.productId)) {
        throw new ApiError(404, 'product_not_found', `No stock for product ${item.productId}`, {
          productId: item.productId,
        });
      }
      if (available.get(item.productId) < item.quantity) {
        throw conflict('insufficient_stock', `Not enough stock for product ${item.productId}`, {
          productId: item.productId,
          available: available.get(item.productId),
        });
      }
    }

    for (const item of wanted) {
      await stockRepo.addQuantity(item.productId, -item.quantity, db);
      await reservationRepo.insert(orderId, item, db);
    }
    await addStockEvents(db, 'reserved', wanted, orderId);
    logger.info(`order ${orderId} reserved ${JSON.stringify(wanted)}`);
    return { created: true, reservation: { orderId, status: 'reserved', items: wanted } };
  });
}

async function release(orderId) {
  return withTransaction(async (db) => {
    await reservationRepo.lockOrder(orderId, db);
    const released = await reservationRepo.setStatus(orderId, 'reserved', 'released', db);
    for (const line of released) {
      await stockRepo.addQuantity(line.product_id, line.quantity, db);
    }

    const all = await reservationRepo.findByOrder(orderId, db);
    if (all.some((r) => r.status === 'confirmed')) {
      throw conflict('already_confirmed', `Order ${orderId} is paid, its stock cannot be released`);
    }
    await addStockEvents(db, 'released', toLines(released), orderId);
    if (released.length) logger.info(`order ${orderId} released ${released.length} line(s)`);
    return toReservation(orderId, all);
  });
}

async function confirm(orderId) {
  return withTransaction(async (db) => {
    await reservationRepo.lockOrder(orderId, db);
    const confirmed = await reservationRepo.setStatus(orderId, 'reserved', 'confirmed', db);
    const all = await reservationRepo.findByOrder(orderId, db);
    if (all.length === 0) throw notFound(`No reservation for order ${orderId}`);
    if (all.some((r) => r.status === 'released')) {
      throw conflict('already_released', `The reservation of order ${orderId} was released`);
    }
    await addStockEvents(db, 'sold', toLines(confirmed), orderId);
    return toReservation(orderId, all);
  });
}

async function listWarehouses() {
  return (await warehouseRepo.listWithStock()).map(toWarehouse);
}

module.exports = { listStock, getStock, createStock, updateStock, deleteStock, reserve, release, confirm, listWarehouses, mergeItems };
