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
  serviceName: 'orders-service',
  port: Number(process.env.PORT || 3001),
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: Number(process.env.DB_PORT || 5433),
    database: process.env.DB_NAME || 'market',
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
  },
  jwtSecret: process.env.JWT_SECRET,
  contractPath:
    process.env.CONTRACT_PATH || path.join(__dirname, '../../../../contracts/orders.v1.yaml'),

  // technical account used to call the other services (role service_account)
  serviceClientId: process.env.SERVICE_CLIENT_ID || 'orders-service',
  serviceApiKey: process.env.SERVICE_API_KEY,

  urls: {
    auth: process.env.AUTH_URL || 'http://localhost:8080',
    catalog: process.env.CATALOG_URL || 'http://localhost:3004',
    inventory: process.env.INVENTORY_URL || 'http://localhost:3002',
    payments: process.env.PAYMENTS_URL || 'http://localhost:3003',
  },

  resilience: {
    timeoutMs: Number(process.env.CALL_TIMEOUT_MS || 2000),
    retries: Number(process.env.CALL_RETRIES || 2),
    // bulkhead: calls in flight at the same time towards one service
    maxConcurrent: Number(process.env.CALL_MAX_CONCURRENT || 10),
    // circuit breaker: opens at 50 % of failures over at least 4 calls in 10 s, retries after 15 s
    errorThresholdPercent: 50,
    volumeThreshold: 4,
    windowMs: 10000,
    resetTimeoutMs: Number(process.env.CIRCUIT_RESET_MS || 15000),
  },

  // Kafka: the outbox relay sends the events of the outbox table every relayMs
  kafka: {
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:29092').split(',').filter(Boolean),
    relayMs: Number(process.env.OUTBOX_RELAY_MS || 1000),
  },

  // pending orders older than this are finished by the recovery job
  stuckOrderSeconds: Number(process.env.STUCK_ORDER_SECONDS || 60),
};
