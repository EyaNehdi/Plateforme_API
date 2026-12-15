const fs = require('fs');
const express = require('express');
const client = require('prom-client');
const { ApolloServer } = require('@apollo/server');
const { expressMiddleware } = require('@as-integrations/express5');
const { ApolloServerPluginLandingPageLocalDefault } = require('@apollo/server/plugin/landingPage/default');

const config = require('./config');
const logger = require('./config/logger');
const resolvers = require('./resolvers');
const { ping } = require('./config/mongo');
const { userFromRequest } = require('./security/auth');
const { register, httpMetrics, metricsEndpoint } = require('./observability/metrics');
const { inventory } = require('./clients/inventoryClient');
const { orders } = require('./clients/ordersClient');

const operations = new client.Counter({
  name: 'graphql_operations_total',
  help: 'GraphQL operations by name, type and result',
  labelNames: ['operation', 'type', 'result'],
  registers: [register],
});

// counts every query / mutation, and whether it ended with errors
const metricsPlugin = {
  async requestDidStart() {
    return {
      async willSendResponse({ operation, operationName, errors }) {
        operations.inc({
          operation: operationName || 'anonymous',
          type: operation?.operation || 'unknown',
          result: errors?.length ? 'error' : 'ok',
        });
      },
    };
  },
};

function formatError(formatted, error) {
  const code = formatted.extensions?.code;
  if (!code || code === 'INTERNAL_SERVER_ERROR') {
    logger.error(`graphql error: ${error?.stack || formatted.message}`);
    return { message: 'Unexpected error', extensions: { code: 'INTERNAL_SERVER_ERROR' } };
  }
  return formatted;
}

async function createApp() {
  // the contract is the schema: the service cannot answer anything that is not in it
  const typeDefs = fs.readFileSync(config.schemaPath, 'utf8');
  const apollo = new ApolloServer({
    typeDefs,
    resolvers,
    introspection: true,
    formatError,
    plugins: [metricsPlugin, ApolloServerPluginLandingPageLocalDefault({ embed: true })],
  });
  await apollo.start();

  const app = express();
  app.disable('x-powered-by');
  app.use(httpMetrics);

  app.get('/health', async (req, res) => {
    const circuits = Object.fromEntries([inventory, orders].map((d) => [d.name, d.state()]));
    let database = 'ok';
    try {
      await ping();
    } catch {
      database = 'down';
    }
    const ok = database === 'ok' && Object.values(circuits).every((s) => s === 'closed');
    res.status(database === 'ok' ? 200 : 503).json({ status: ok ? 'ok' : 'degraded', checks: { database }, circuits });
  });
  app.get('/metrics', metricsEndpoint);

  app.use(
    '/v1/graphql',
    express.json({ limit: '100kb' }),
    expressMiddleware(apollo, { context: async ({ req }) => ({ user: userFromRequest(req) }) }),
  );

  app.use((req, res) => res.status(404).json({ error: 'not_found', message: `No route ${req.method} ${req.path}` }));
  return { app, apollo };
}

module.exports = { createApp };
