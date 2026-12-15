const { pool } = require('../config/db');

const SUMMARY_SELECT = `
  SELECT o.id, o.customer_id, c.name AS customer_name, c.email AS customer_email, o.total_cents, o.status, o.created_at
  FROM orders.orders o
  JOIN orders.customers c ON c.id = o.customer_id`;

async function list({ status, productId, limit }, db = pool) {
  const { rows } = await db.query(
    `${SUMMARY_SELECT}
     WHERE ($1::text IS NULL OR o.status = $1)
       AND ($3::int IS NULL OR EXISTS (
             SELECT 1 FROM orders.order_items i WHERE i.order_id = o.id AND i.product_id = $3))
     ORDER BY o.created_at DESC, o.id DESC
     LIMIT $2`,
    [status ?? null, limit, productId ?? null],
  );
  return rows;
}

async function findById(id, db = pool) {
  const { rows } = await db.query(`${SUMMARY_SELECT} WHERE o.id = $1`, [id]);
  if (!rows[0]) return null;
  const items = await db.query(
    `SELECT product_id, quantity, unit_price_cents, item_type FROM orders.order_items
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

async function insertItem(orderId, { productId, quantity, unitPriceCents, itemType }, db) {
  await db.query(
    `INSERT INTO orders.order_items (order_id, product_id, quantity, unit_price_cents, item_type)
     VALUES ($1, $2, $3, $4, $5)`,
    [orderId, productId, quantity, unitPriceCents, itemType],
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

// Figures of one day (Paris time), straight from the orders table.
// Kept until the streaming KPIs (Kafka + Spark) take over the overview screen.
const COUNTED = ['paid', 'preparing', 'delivered'];

async function dayStats(db = pool) {
  const { rows } = await db.query(
    `WITH bounds AS (
       SELECT (date_trunc('day', now() AT TIME ZONE 'Europe/Paris')) AT TIME ZONE 'Europe/Paris' AS today
     ),
     recent AS (
       SELECT o.*, (o.created_at >= b.today) AS is_today
       FROM orders.orders o, bounds b
       WHERE o.created_at >= b.today - interval '1 day'
     )
     SELECT
       count(*) FILTER (WHERE is_today)                                        AS orders_count,
       count(*) FILTER (WHERE is_today AND status = ANY($1))                   AS paid_count,
       coalesce(sum(total_cents) FILTER (WHERE is_today AND status = ANY($1)), 0) AS revenue_cents,
       count(*) FILTER (WHERE is_today AND status = 'payment_failed')          AS payment_failed_count,
       count(*) FILTER (WHERE is_today AND status = 'pending')                 AS pending_count,
       count(*) FILTER (WHERE NOT is_today)                                    AS y_orders_count,
       coalesce(sum(total_cents) FILTER (WHERE NOT is_today AND status = ANY($1)), 0) AS y_revenue_cents
     FROM recent`,
    [COUNTED],
  );
  const hours = await db.query(
    `SELECT h AS hour, count(o.id) AS orders, coalesce(sum(o.total_cents) FILTER (WHERE o.status = ANY($1)), 0) AS revenue_cents
     FROM generate_series(0, 23) h
     LEFT JOIN orders.orders o
       ON o.created_at >= (date_trunc('day', now() AT TIME ZONE 'Europe/Paris')) AT TIME ZONE 'Europe/Paris'
      AND extract(hour FROM o.created_at AT TIME ZONE 'Europe/Paris') = h
     GROUP BY h ORDER BY h`,
    [COUNTED],
  );
  return { ...rows[0], by_hour: hours.rows };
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
  dayStats,
  listCustomers,
};
