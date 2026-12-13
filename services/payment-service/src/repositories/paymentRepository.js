const { pool } = require('../config/db');

const COLUMNS = 'id, order_id, amount_cents, status, reason, created_at';

async function findByOrder(orderId, db = pool) {
  const { rows } = await db.query(`SELECT ${COLUMNS} FROM payments.payments WHERE order_id = $1`, [orderId]);
  return rows[0] || null;
}

async function findById(id, db = pool) {
  const { rows } = await db.query(`SELECT ${COLUMNS} FROM payments.payments WHERE id = $1`, [id]);
  return rows[0] || null;
}

async function list({ orderId, limit }, db = pool) {
  const { rows } = await db.query(
    `SELECT ${COLUMNS} FROM payments.payments
     WHERE $1::int IS NULL OR order_id = $1
     ORDER BY created_at DESC, id DESC
     LIMIT $2`,
    [orderId ?? null, limit],
  );
  return rows;
}

async function insert({ orderId, amountCents, status, reason }, db = pool) {
  const { rows } = await db.query(
    `INSERT INTO payments.payments (order_id, amount_cents, status, reason)
     VALUES ($1, $2, $3, $4)
     RETURNING ${COLUMNS}`,
    [orderId, amountCents, status, reason],
  );
  return rows[0];
}

module.exports = { findByOrder, findById, list, insert };
