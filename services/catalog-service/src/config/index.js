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
  serviceName: 'catalog-service',
  port: Number(process.env.PORT || 3004),
  mongoUrl: process.env.MONGO_URL,
  mongoDb: process.env.MONGO_DB || 'market',
  jwtSecret: process.env.JWT_SECRET,
  schemaPath: process.env.CONTRACT_PATH || path.join(__dirname, '../../../../contracts/catalog.v1.graphql'),

  // technical account used to call inventory-service and orders-service
  serviceClientId: process.env.SERVICE_CLIENT_ID || 'catalog-service',
  serviceApiKey: process.env.SERVICE_API_KEY,

  // Kafka: the outbox relay sends the events of the outbox collection every relayMs
  kafka: {
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:29092').split(',').filter(Boolean),
    relayMs: Number(process.env.OUTBOX_RELAY_MS || 1000),
  },

  urls: {
    auth: process.env.AUTH_URL || 'http://localhost:8080',
    inventory: process.env.INVENTORY_URL || 'http://localhost:3002',
    orders: process.env.ORDERS_URL || 'http://localhost:3001',
  },

  resilience: {
    timeoutMs: Number(process.env.CALL_TIMEOUT_MS || 2000),
    retries: Number(process.env.CALL_RETRIES || 2),
    maxConcurrent: Number(process.env.CALL_MAX_CONCURRENT || 10),
    errorThresholdPercent: 50,
    volumeThreshold: 4,
    windowMs: 10000,
    resetTimeoutMs: Number(process.env.CIRCUIT_RESET_MS || 15000),
  },
};
