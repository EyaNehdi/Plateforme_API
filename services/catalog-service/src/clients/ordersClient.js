const config = require('../config');
const { createDependency } = require('./http');
const { getServiceToken } = require('./serviceToken');

const orders = createDependency('orders-service');

// "a product already ordered is archived, never deleted": only orders-service knows
async function wasOrdered(productId) {
  const list = await orders.call(`${config.urls.orders}/v1/orders?productId=${productId}&limit=1`, {
    token: await getServiceToken(),
  });
  return list.length > 0;
}

module.exports = { wasOrdered, orders };
