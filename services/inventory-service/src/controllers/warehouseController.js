const stockService = require('../services/stockService');

async function list(req, res) {
  res.json(await stockService.listWarehouses());
}

module.exports = { list };
