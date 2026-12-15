const paymentRepo = require('../repositories/paymentRepository');
const config = require('../config');
const logger = require('../config/logger');
const { notFound, conflict } = require('../exceptions/ApiError');
const { toPayment } = require('../dto/mappers');
const { withTransaction } = require('../config/db');
const outbox = require('../events/outbox');
const { paymentEvent, TOPIC } = require('../events/paymentEvents');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function replay(existing, amountCents) {
  if (existing.amount_cents !== amountCents) {
    throw conflict('payment_conflict', `Order ${existing.order_id} was already paid with another amount`);
  }
  return { created: false, payment: toPayment(existing) };
}

// orderId is the idempotency key: a retried call never charges twice
async function pay(orderId, amountCents) {
  if (config.delayMs > 0) await sleep(config.delayMs);

  const existing = await paymentRepo.findByOrder(orderId);
  if (existing) return replay(existing, amountCents);

  const accepted = amountCents <= config.limitCents;
  try {
    // the payment and its Kafka event are saved together (outbox)
    const row = await withTransaction(async (db) => {
      const inserted = await paymentRepo.insert(
        {
          orderId,
          amountCents,
          status: accepted ? 'accepted' : 'refused',
          reason: accepted ? null : 'amount_over_limit',
        },
        db,
      );
      await outbox.addEvent(db, TOPIC, paymentEvent(inserted));
      return inserted;
    });
    logger.info(`order ${orderId} payment ${row.status} (${amountCents} cents)`);
    return { created: true, payment: toPayment(row) };
  } catch (err) {
    // two calls for the same order at the same time: the second one hits UNIQUE(order_id)
    if (err.code === '23505') return replay(await paymentRepo.findByOrder(orderId), amountCents);
    throw err;
  }
}

async function list(filters) {
  return (await paymentRepo.list(filters)).map(toPayment);
}

async function getById(id) {
  const row = await paymentRepo.findById(id);
  if (!row) throw notFound(`Payment ${id} not found`);
  return toPayment(row);
}

module.exports = { pay, list, getById };
