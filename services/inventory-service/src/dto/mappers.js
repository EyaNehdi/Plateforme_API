const config = require('../config');

const toStock = (row) => ({
  productId: row.product_id,
  warehouseId: row.warehouse_id,
  quantity: row.quantity,
  reserved: row.reserved ?? 0,
  updatedAt: row.updated_at,
});

const toReservation = (orderId, rows, fallbackStatus = 'released') => ({
  orderId,
  status: rows[0]?.status ?? fallbackStatus,
  items: rows.map((r) => ({ productId: r.product_id, quantity: r.quantity })),
});

function toWarehouse(row) {
  const fillRate = Math.round((1000 * row.stock_units) / row.capacity_units) / 10;
  return {
    id: row.id,
    name: row.name,
    capacityUnits: row.capacity_units,
    stockUnits: row.stock_units,
    fillRate,
    status: fillRate > config.nearSaturationPercent ? 'near_saturation' : 'normal',
  };
}

module.exports = { toStock, toReservation, toWarehouse };
