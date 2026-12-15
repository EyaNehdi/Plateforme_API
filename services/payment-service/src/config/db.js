const { Pool } = require('pg');
const config = require('./index');
const logger = require('./logger');

const pool = new Pool({
  ...config.db,
  max: 10,
  connectionTimeoutMillis: 3000,
  statement_timeout: 5000,
});

pool.on('error', (err) => logger.error(`postgres pool error: ${err.message}`));

async function withTransaction(work) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

module.exports = { pool, withTransaction };
