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
  serviceName: 'payment-service',
  port: Number(process.env.PORT || 3003),
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: Number(process.env.DB_PORT || 5433),
    database: process.env.DB_NAME || 'market',
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
  },
  jwtSecret: process.env.JWT_SECRET,
  contractPath:
    process.env.CONTRACT_PATH || path.join(__dirname, '../../../../contracts/payments.v1.yaml'),
  // rule of the exercise: refused above 200 EUR
  limitCents: Number(process.env.PAYMENT_LIMIT_CENTS || 20000),
  // fake bank latency, to show timeouts and the circuit breaker in orders-service
  delayMs: Number(process.env.PAYMENT_DELAY_MS || 0),
  // Kafka: the outbox relay sends the events of the outbox table every relayMs
  kafka: {
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:29092').split(',').filter(Boolean),
    relayMs: Number(process.env.OUTBOX_RELAY_MS || 1000),
  },
};
