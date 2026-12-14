const config = require('./config');
const logger = require('./config/logger');
const { connect } = require('./config/mongo');
const { createApp } = require('./app');

for (const name of ['MONGO_URL', 'JWT_SECRET', 'SERVICE_API_KEY']) {
  if (!process.env[name]) {
    logger.error(`missing environment variable ${name} (see .env.example)`);
    process.exit(1);
  }
}

async function start() {
  await connect();
  const { app } = await createApp();
  const server = app.listen(config.port, () => logger.info(`listening on port ${config.port}, GraphQL on /v1/graphql`));
  process.on('SIGTERM', () => server.close(() => process.exit(0)));
}

start().catch((err) => {
  logger.error(`cannot start: ${err.message}`);
  process.exit(1);
});
