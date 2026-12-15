const { Pool } = require('pg');
const config = require('./index');
const logger = require('./logger');

// Read only: the analytics_reader login has SELECT rights and nothing else
const pool = new Pool({
  ...config.db,
  max: 10,
  connectionTimeoutMillis: 3000,
  statement_timeout: 5000,
});

pool.on('error', (err) => logger.error(`postgres pool error: ${err.message}`));

module.exports = { pool };
