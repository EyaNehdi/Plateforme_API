const { pool } = require('../config/db');

// Every function takes the db to use: the pool, or a client inside a transaction
const STOCK_SELECT = `
  SELECT s.product_id, s.warehouse_id, s.quantity, s.updated_at,
         COALESCE(r.reserved, 0)::int AS reserved
  FROM inventory.stock s
  LEFT JOIN (
    SELECT product_id, SUM(quantity) AS reserved
    FROM inventory.reservations
    WHERE status = 'reserved'
    GROUP BY product_id
  ) r USING (product_id)`;

async function list({ maxQuantity } = {}, db = pool) {
  const { rows } = await db.query(
    `${STOCK_SELECT}
     WHERE $1::int IS NULL OR s.quantity <= $1
     ORDER BY s.quantity, s.product_id`,
    [maxQuantity ?? null],
  );
  return rows;
}

async function findByProduct(productId, db = pool) {
  const { rows } = await db.query(`${STOCK_SELECT} WHERE s.product_id = $1`, [productId]);
  return rows[0] || null;
}

async function insert({ productId, warehouseId, quantity }, db = pool) {
  await db.query(
    'INSERT INTO inventory.stock (product_id, warehouse_id, quantity) VALUES ($1, $2, $3)',
    [productId, warehouseId ?? null, quantity],
  );
}

async function update(productId, { quantity, warehouseId }, db = pool) {
  // warehouseId absent from the body = keep the current one
  const { rowCount } = await db.query(
    `UPDATE inventory.stock
     SET quantity = $2,
         warehouse_id = CASE WHEN $3::boolean THEN $4::int ELSE warehouse_id END,
         updated_at = now()
     WHERE product_id = $1`,
    [productId, quantity, warehouseId !== undefined, warehouseId ?? null],
  );
  return rowCount > 0;
}

async function warehouseExists(warehouseId, db = pool) {
  const { rowCount } = await db.query('SELECT 1 FROM inventory.warehouses WHERE id = $1', [warehouseId]);
  return rowCount > 0;
}

// Rows locked until the end of the transaction, always in the same order to avoid deadlocks
async function lockProducts(productIds, db) {
  const { rows } = await db.query(
    `SELECT product_id, quantity FROM inventory.stock
     WHERE product_id = ANY($1::int[])
     ORDER BY product_id
     FOR UPDATE`,
    [productIds],
  );
  return rows;
}

async function addQuantity(productId, delta, db) {
  await db.query(
    'UPDATE inventory.stock SET quantity = quantity + $2, updated_at = now() WHERE product_id = $1',
    [productId, delta],
  );
}

// State of the stock lines after a movement, for the Kafka events (inventory.events)
async function snapshots(productIds, db = pool) {
  const { rows } = await db.query(
    `SELECT s.product_id, s.warehouse_id, s.quantity,
            COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'reserved'), 0)::int  AS reserved,
            COALESCE(SUM(r.quantity) FILTER (WHERE r.status = 'confirmed'), 0)::int AS sold,
            w.capacity_units AS warehouse_capacity,
            (SELECT COALESCE(SUM(x.quantity), 0)::int FROM inventory.stock x
             WHERE x.warehouse_id = s.warehouse_id) AS warehouse_units
     FROM inventory.stock s
     LEFT JOIN inventory.reservations r ON r.product_id = s.product_id
     LEFT JOIN inventory.warehouses w ON w.id = s.warehouse_id
     WHERE s.product_id = ANY($1::int[])
     GROUP BY s.product_id, w.capacity_units`,
    [productIds],
  );
  return rows;
}

async function hasReservations(productId, db = pool) {
  const { rowCount } = await db.query('SELECT 1 FROM inventory.reservations WHERE product_id = $1 LIMIT 1', [productId]);
  return rowCount > 0;
}

async function remove(productId, db = pool) {
  const { rowCount } = await db.query('DELETE FROM inventory.stock WHERE product_id = $1', [productId]);
  return rowCount > 0;
}

module.exports = {
  list,
  findByProduct,
  insert,
  update,
  warehouseExists,
  lockProducts,
  addQuantity,
  snapshots,
  hasReservations,
  remove,
};
