const config = require('../config');
const { createDependency } = require('./http');
const { getServiceToken } = require('./serviceToken');

const inventory = createDependency('inventory-service');

// The stock line of a new product: no FK across services, so the catalog creates it itself
async function createStock(productId, warehouseId, quantity) {
  return inventory.call(`${config.urls.inventory}/v1/stock`, {
    method: 'POST',
    token: await getServiceToken(),
    body: { productId, warehouseId: warehouseId ?? null, quantity },
  });
}

async function deleteStock(productId) {
  return inventory.call(`${config.urls.inventory}/v1/stock/${productId}`, {
    method: 'DELETE',
    token: await getServiceToken(),
  });
}

module.exports = { createStock, deleteStock, inventory };
