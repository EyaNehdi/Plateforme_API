const env = process.env;

module.exports = {
  serviceName: 'notification-service',
  port: Number(env.PORT || 3007),
  kafka: {
    brokers: (env.KAFKA_BROKERS || 'localhost:29092').split(',').filter(Boolean),
    topic: 'orders.events',
    groupId: env.KAFKA_GROUP_ID || 'notification-service',
  },
  urls: {
    auth: env.AUTH_URL || 'http://localhost:8080',
    orders: env.ORDERS_URL || 'http://localhost:3001',
    catalog: env.CATALOG_URL || 'http://localhost:3004',
  },
  serviceClientId: env.SERVICE_CLIENT_ID || 'notification-service',
  serviceApiKey: env.SERVICE_API_KEY,
  smtp: {
    host: env.SMTP_HOST || 'localhost',
    port: Number(env.SMTP_PORT || 1025),
    from: env.MAIL_FROM || 'Market <commandes@market.local>',
  },
};
