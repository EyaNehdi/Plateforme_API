async function lockOrder(orderId, db) {
  // two calls for the same order wait for each other (released at COMMIT / ROLLBACK)
  await db.query('SELECT pg_advisory_xact_lock(42, $1)', [orderId]);
}

async function findByOrder(orderId, db) {
  const { rows } = await db.query(
    `SELECT product_id, quantity, status FROM inventory.reservations
     WHERE order_id = $1 ORDER BY product_id`,
    [orderId],
  );
  return rows;
}

async function insert(orderId, { productId, quantity }, db) {
  await db.query(
    'INSERT INTO inventory.reservations (order_id, product_id, quantity) VALUES ($1, $2, $3)',
    [orderId, productId, quantity],
  );
}

async function setStatus(orderId, from, to, db) {
  const { rows } = await db.query(
    `UPDATE inventory.reservations SET status = $3, updated_at = now()
     WHERE order_id = $1 AND status = $2
     RETURNING product_id, quantity`,
    [orderId, from, to],
  );
  return rows;
}

module.exports = { lockOrder, findByOrder, insert, setStatus };
