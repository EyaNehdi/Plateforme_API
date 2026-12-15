const fs = require('fs');
const express = require('express');
const yaml = require('js-yaml');
const swaggerUi = require('swagger-ui-express');
const OpenApiValidator = require('express-openapi-validator');

const config = require('./config');
const routes = require('./routes');
const { authenticate } = require('./security/auth');
const { httpMetrics, metricsEndpoint } = require('./observability/metrics');
require('./observability/streamMetrics');
const { errorHandler, notFoundRoute } = require('./exceptions/errorHandler');
const { pool } = require('./config/db');

function createApp() {
  const contract = yaml.load(fs.readFileSync(config.contractPath, 'utf8'));
  const app = express();
  app.disable('x-powered-by');
  app.use(express.json({ limit: '100kb' }));
  app.use(httpMetrics);

  app.get('/health', async (req, res) => {
    try {
      await pool.query('SELECT 1');
      res.json({ status: 'ok', checks: { database: 'ok' } });
    } catch {
      res.status(503).json({ status: 'degraded', checks: { database: 'down' } });
    }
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
