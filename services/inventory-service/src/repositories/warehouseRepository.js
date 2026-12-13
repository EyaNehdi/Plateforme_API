const { pool } = require('../config/db');

async function listWithStock(db = pool) {
  const { rows } = await db.query(
    `SELECT w.id, w.name, w.capacity_units, COALESCE(SUM(s.quantity), 0)::int AS stock_units
     FROM inventory.warehouses w
     LEFT JOIN inventory.stock s ON s.warehouse_id = w.id
     GROUP BY w.id
     ORDER BY w.id`,
  );
  return rows;
}

module.exports = { listWithStock };
