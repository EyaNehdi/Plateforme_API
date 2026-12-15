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
  serviceName: 'dashboard-api',
  port: Number(process.env.PORT || 3005),
  // analytics_reader: read-only login on the analytics schema (db/init/20_analytics_roles.sh)
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: Number(process.env.DB_PORT || 5433),
    database: process.env.DB_NAME || 'market',
    user: process.env.DB_USER || 'analytics_reader',
    password: process.env.DB_PASSWORD,
  },
  jwtSecret: process.env.JWT_SECRET,
  contractPath:
    process.env.CONTRACT_PATH || path.join(__dirname, '../../../../contracts/dashboard.v1.yaml'),
  timezone: 'Europe/Paris',
  // a Spark query with more unread Kafka messages than this is degraded (brief: lag < 1000)
  maxLag: Number(process.env.MAX_KAFKA_LAG || 1000),
};
