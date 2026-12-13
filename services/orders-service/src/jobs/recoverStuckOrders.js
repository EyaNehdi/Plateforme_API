const orderRepo = require('../repositories/orderRepository');
const inventory = require('../clients/inventoryClient');
const payments = require('../clients/paymentsClient');
const config = require('../config');
const logger = require('../config/logger');

/*
 * Finishes the Sagas that stopped in the middle (orders-service crashed, or a
 * service was down during the compensation). Payment decides:
 *   accepted        -> confirm the stock, order paid
 *   refused / none  -> release the stock, order payment_failed / cancelled
 * Every call is idempotent, so running it twice on the same order is safe.
 */
async function recoverStuckOrders() {
  const stuck = await orderRepo.findStuck(config.stuckOrderSeconds);
  for (const order of stuck) {
    try {
      const payment = await payments.findByOrder(order.id);
      if (payment?.status === 'accepted') {
        await inventory.confirm(order.id).catch(() => {});
        await orderRepo.updateStatus(order.id, 'pending', 'paid');
        logger.info(`recovery: order ${order.id} was paid, now paid`);
      } else {
        await inventory.release(order.id);
        const status = payment ? 'payment_failed' : 'cancelled';
        await orderRepo.updateStatus(order.id, 'pending', status);
        logger.info(`recovery: order ${order.id} stock released, now ${status}`);
      }
    } catch (err) {
      logger.warn(`recovery: order ${order.id} still pending (${err.message})`);
    }
  }
}

function startRecoveryJob(everyMs = 30000) {
  const timer = setInterval(() => {
    recoverStuckOrders().catch((err) => logger.error(`recovery job failed: ${err.message}`));
  }, everyMs);
  timer.unref();
  return timer;
}

module.exports = { recoverStuckOrders, startRecoveryJob };
