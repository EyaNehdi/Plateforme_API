const { pool } = require('../config/db');

const SUMMARY_SELECT = `
  SELECT o.id, o.customer_id, c.name AS customer_name, o.total_cents, o.status, o.created_at
  FROM orders.orders o
  JOIN orders.customers c ON c.id = o.customer_id`;

async function list({ status, limit }, db = pool) {
  const { rows } = await db.query(
    `${SUMMARY_SELECT}
     WHERE $1::text IS NULL OR o.status = $1
     ORDER BY o.created_at DESC, o.id DESC
     LIMIT $2`,
    [status ?? null, limit],
  );
  return rows;
}

async function findById(id, db = pool) {
  const { rows } = await db.query(`${SUMMARY_SELECT} WHERE o.id = $1`, [id]);
  if (!rows[0]) return null;
  const items = await db.query(
    `SELECT product_id, quantity, unit_price_cents FROM orders.order_items
     WHERE order_id = $1 ORDER BY id`,
    [id],
  );
  return { ...rows[0], items: items.rows };
}

async function findIdByIdempotencyKey(key, db = pool) {
  const { rows } = await db.query('SELECT id FROM orders.orders WHERE idempotency_key = $1', [key]);
  return rows[0]?.id ?? null;
}

async function customerExists(customerId, db = pool) {
  const { rowCount } = await db.query('SELECT 1 FROM orders.customers WHERE id = $1', [customerId]);
  return rowCount > 0;
}

async function insertOrder({ customerId, totalCents, idempotencyKey }, db) {
  const { rows } = await db.query(
    `INSERT INTO orders.orders (customer_id, status, total_cents, idempotency_key)
     VALUES ($1, 'pending', $2, $3)
     RETURNING id`,
    [customerId, totalCents, idempotencyKey ?? null],
  );
  return rows[0].id;
}

async function insertItem(orderId, { productId, quantity, unitPriceCents }, db) {
  await db.query(
    `INSERT INTO orders.order_items (order_id, product_id, quantity, unit_price_cents)
     VALUES ($1, $2, $3, $4)`,
    [orderId, productId, quantity, unitPriceCents],
  );
}

// Only moves from the expected status: two workers cannot finish the same order differently
async function updateStatus(id, from, to, db = pool) {
  const { rowCount } = await db.query(
    'UPDATE orders.orders SET status = $3 WHERE id = $1 AND status = ANY($2::text[])',
    [id, [].concat(from), to],
  );
  return rowCount > 0;
}

async function findStuck(olderThanSeconds, db = pool) {
  const { rows } = await db.query(
    `SELECT id, total_cents FROM orders.orders
     WHERE status = 'pending' AND created_at < now() - make_interval(secs => $1)
     ORDER BY id LIMIT 20`,
    [olderThanSeconds],
  );
  return rows;
}

async function listCustomers(db = pool) {
  const { rows } = await db.query('SELECT id, name, email FROM orders.customers ORDER BY id');
  return rows;
}

module.exports = {
  list,
  findById,
  findIdByIdempotencyKey,
  customerExists,
  insertOrder,
  insertItem,
  updateStatus,
  findStuck,
  listCustomers,
};
