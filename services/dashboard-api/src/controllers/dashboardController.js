const dashboard = require('../services/dashboardService');

async function summary(req, res) {
  res.json(await dashboard.summary());
}

async function alerts(req, res) {
  res.json(await dashboard.alerts(Number(req.query.limit ?? 10)));
}

async function stream(req, res) {
  res.json(await dashboard.stream());
}

module.exports = { summary, alerts, stream };
