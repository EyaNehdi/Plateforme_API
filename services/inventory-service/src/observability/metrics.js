const client = require('prom-client');
const { serviceName } = require('../config');

// Same metric names in every service, told apart by the "service" label
const register = new client.Registry();
register.setDefaultLabels({ service: serviceName });
client.collectDefaultMetrics({ register });

const httpDuration = new client.Histogram({
  name: 'http_server_request_duration_seconds',
  help: 'HTTP requests handled by the service',
  labelNames: ['method', 'route', 'status'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

function httpMetrics(req, res, next) {
  const stop = httpDuration.startTimer();
  res.on('finish', () => {
    // route template (/v1/stock/:productId) and not the real path, to keep few series
    const route = req.route ? req.baseUrl + req.route.path : 'unmatched';
    stop({ method: req.method, route, status: res.statusCode });
  });
  next();
}

async function metricsEndpoint(req, res) {
  res.set('Content-Type', register.contentType);
  res.send(await register.metrics());
}

module.exports = { register, httpMetrics, metricsEndpoint };
