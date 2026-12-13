const config = require('../config');
const { createDependency } = require('./http');
const { getServiceToken } = require('./serviceToken');

const inventory = createDependency('inventory-service');

async function post(path, body) {
  return inventory.call(`${config.urls.inventory}${path}`, { method: 'POST', token: await getServiceToken(), body });
}

// all three are idempotent on orderId, so retries are safe
const reserve = (orderId, items) => post('/v1/stock/reserve', { orderId, items });
const release = (orderId) => post('/v1/stock/release', { orderId });
const confirm = (orderId) => post('/v1/stock/confirm', { orderId });

module.exports = { reserve, release, confirm, inventory };
