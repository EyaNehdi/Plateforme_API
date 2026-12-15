// must stay the first line: see observability/tracing.js
require('./observability/tracing');
const config = require('./config');
const logger = require('./config/logger');
const { createApp } = require('./app');
const { startRelay } = require('./events/relay');

for (const name of ['DB_USER', 'DB_PASSWORD', 'JWT_SECRET']) {
  if (!process.env[name]) {
    logger.error(`missing environment variable ${name} (see .env.example)`);
    process.exit(1);
  }
}

const server = createApp().listen(config.port, () => {
  logger.info(`listening on port ${config.port}`);
});
startRelay();

process.on('SIGTERM', () => server.close(() => process.exit(0)));
