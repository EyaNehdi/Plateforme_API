const fs = require('fs');
const express = require('express');
const yaml = require('js-yaml');
const swaggerUi = require('swagger-ui-express');
const OpenApiValidator = require('express-openapi-validator');

const config = require('./config');
const routes = require('./routes');
const { authenticate } = require('./security/auth');
const { httpMetrics, metricsEndpoint } = require('./observability/metrics');
const { errorHandler, notFoundRoute } = require('./exceptions/errorHandler');
const { pool } = require('./config/db');
const { catalog } = require('./clients/catalogClient');
const { inventory } = require('./clients/inventoryClient');
const { payments } = require('./clients/paymentsClient');

function createApp() {
  const contract = yaml.load(fs.readFileSync(config.contractPath, 'utf8'));
  const app = express();
  app.disable('x-powered-by');
  app.use(express.json({ limit: '100kb' }));
  app.use(httpMetrics);

  // degraded if the database is down or a circuit breaker is open
  app.get('/health', async (req, res) => {
    const circuits = Object.fromEntries([catalog, inventory, payments].map((d) => [d.name, d.state()]));
    let database = 'ok';
    try {
      await pool.query('SELECT 1');
    } catch {
      database = 'down';
    }
    const ok = database === 'ok' && Object.values(circuits).every((s) => s === 'closed');
    res.status(database === 'ok' ? 200 : 503).json({ status: ok ? 'ok' : 'degraded', checks: { database }, circuits });
  });
  app.get('/metrics', metricsEndpoint);
  app.use('/docs', swaggerUi.serve, swaggerUi.setup(contract));

  // 401 first, then the contract (400), then the role of each route (403)
  app.use('/v1', authenticate);
  app.use(
    OpenApiValidator.middleware({
      apiSpec: contract,
      validateRequests: true,
      validateResponses: false,
      validateSecurity: false,
      ignorePaths: /^\/(docs|metrics)/,
    }),
  );
  app.use(routes);

  app.use(notFoundRoute);
  app.use(errorHandler);
  return app;
}

module.exports = { createApp };
