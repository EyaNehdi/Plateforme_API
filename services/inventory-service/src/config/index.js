const path = require('path');

// Locally the values come from .env, in docker-compose from env_file
if (process.env.NODE_ENV !== 'test') {
  try {
    process.loadEnvFile(path.join(__dirname, '../../.env'));
  } catch {
    // no .env file
  }
}

module.exports = {
  serviceName: 'inventory-service',
  port: Number(process.env.PORT || 3002),
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: Number(process.env.DB_PORT || 5433),
    database: process.env.DB_NAME || 'market',
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
  },
  jwtSecret: process.env.JWT_SECRET,
  contractPath:
    process.env.CONTRACT_PATH || path.join(__dirname, '../../../../contracts/inventory.v1.yaml'),
  nearSaturationPercent: Number(process.env.NEAR_SATURATION_PERCENT || 90),
};
