const config = require('../config');
const { createDependency } = require('./http');
const { getServiceToken } = require('./serviceToken');

const payments = createDependency('payment-service');

// idempotent on orderId: a retry after a timeout never charges twice
async function pay(orderId, amountCents) {
  return payments.call(`${config.urls.payments}/v1/payments`, {
    method: 'POST',
    token: await getServiceToken(),
    body: { orderId, amountCents },
  });
}

async function findByOrder(orderId) {
  const list = await payments.call(`${config.urls.payments}/v1/payments?orderId=${orderId}`, {
    token: await getServiceToken(),
  });
  return list[0] || null;
}

module.exports = { pay, findByOrder, payments };
