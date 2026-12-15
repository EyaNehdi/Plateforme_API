const { envelope } = require('./envelope');
const config = require('../config');

const TOPIC = 'inventory.events';

const rate = (part, total) => (total > 0 ? Math.round(Math.min(part / total, 1) * 10000) / 10000 : 0);

/*
 * One stock movement + the state AFTER it, so Spark needs no database to raise its alerts.
 *   action : reserved | sold | released | restocked
 *   line   : { productId, quantity } of the movement
 *   snap   : row of stockRepository.snapshots (stock, reserved, sold, warehouse load)
 * A product without warehouse is a concert seat category (seats_*), the others are merch (merch_*).
 * Returns null when the contract has no event for it (concert seats are never "restocked").
 */
function stockEvent(action, line, snap, orderId = null) {
  const common = {
    product_id: String(line.productId),
    quantity: line.quantity,
    order_id: orderId == null ? null : String(orderId),
  };

  if (snap.warehouse_id == null) {
    if (action === 'restocked') return null;
    // quantity in stock = seats still free; seats taken = reserved + sold
    const capacity = snap.quantity + snap.reserved + snap.sold;
    return envelope(`seats_${action}`, line.productId, {
      kind: 'concert',
      ...common,
      // not stored by inventory: the lakehouse gets them from the catalog by product_id
      category_code: null,
      venue_id: null,
      capacity,
      sold: snap.sold,
      reserved: snap.reserved,
      fill_rate: rate(snap.reserved + snap.sold, capacity),
    });
  }

  // key = warehouse: all the movements of one warehouse in order, for its saturation
  return envelope(`merch_${action}`, snap.warehouse_id, {
    kind: 'merch',
    ...common,
    sku: String(line.productId), // one stock line per merch product: sku = product_id
    warehouse_id: String(snap.warehouse_id),
    sku_available: snap.quantity, // reserved units are already out of the quantity
    low_stock_threshold: config.lowStockThreshold,
    warehouse_units: snap.warehouse_units,
    warehouse_capacity: snap.warehouse_capacity,
    fill_rate: rate(snap.warehouse_units, snap.warehouse_capacity),
  });
}

module.exports = { stockEvent, TOPIC };
