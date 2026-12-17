// Listens to orders.events and sends a confirmation email for every order_paid event.
// Delivery is "at least once": the Kafka offset is committed after the email is sent. A replayed
// event (same event_id) is skipped while the service runs; after a restart, the consumer group
// starts from its last committed offset, so already-sent emails are not sent again.
const express = require('express');
const { Kafka, logLevel } = require('kafkajs');
const nodemailer = require('nodemailer');
const client = require('prom-client');
const config = require('./config');
const logger = require('./logger');
const { getOrder, getCustomer, getProductNames } = require('./clients');
const { buildConfirmationEmail } = require('./email');

client.collectDefaultMetrics({ labels: { service: config.serviceName } });
const sent = new client.Counter({
  name: 'notification_emails_total',
  help: 'Confirmation emails, by result',
  labelNames: ['result'],
});

const transport = nodemailer.createTransport({ host: config.smtp.host, port: config.smtp.port, secure: false });
const seen = new Set(); // event_ids already handled (bounded below)
let consumerUp = false;

async function handle(event) {
  if (event.event_type !== 'order_paid' || seen.has(event.event_id)) return;
  const orderId = event.payload?.order_id;
  const order = await getOrder(orderId);
  const customer = await getCustomer(order.customerId);
  if (!customer?.email) {
    logger.warn(`order ${orderId}: customer ${order.customerId} has no email, nothing sent`);
    sent.inc({ result: 'skipped' });
    return;
  }
  const names = await getProductNames(order.items.map((i) => i.productId));
  const mail = buildConfirmationEmail(order, customer, names);
  await transport.sendMail({ from: config.smtp.from, ...mail, messageId: `<${event.event_id}@market.local>` });
  seen.add(event.event_id);
  if (seen.size > 10000) seen.delete(seen.values().next().value);
  sent.inc({ result: 'sent' });
  logger.info(`confirmation email sent for order ${orderId} (event ${event.event_id})`);
}

async function startConsumer() {
  const kafka = new Kafka({ clientId: config.serviceName, brokers: config.kafka.brokers, logLevel: logLevel.WARN });
  const consumer = kafka.consumer({ groupId: config.kafka.groupId });
  consumer.on(consumer.events.CRASH, (e) => {
    consumerUp = false;
    logger.error(`consumer crashed: ${e.payload.error.message}`);
  });
  consumer.on(consumer.events.GROUP_JOIN, () => { consumerUp = true; });
  await consumer.connect();
  // first start: only new orders get an email, not the whole history of the topic
  await consumer.subscribe({ topic: config.kafka.topic, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      let event;
      try {
        event = JSON.parse(message.value.toString());
      } catch {
        logger.warn('unreadable message skipped');
        return;
      }
      try {
        await handle(event);
      } catch (err) {
        sent.inc({ result: 'error' });
        logger.error(`event ${event.event_id}: ${err.message}`);
        throw err; // kafkajs retries the message; the offset is not committed
      }
    },
  });
}

const app = express();
app.get('/health', (req, res) => res.status(consumerUp ? 200 : 503).json({ status: consumerUp ? 'UP' : 'DOWN', kafka: consumerUp }));
app.get('/metrics', async (req, res) => {
  res.set('Content-Type', client.register.contentType);
  res.send(await client.register.metrics());
});
app.listen(config.port, () => logger.info(`listening on ${config.port}`));

(async function boot() {
  try {
    await startConsumer();
  } catch (err) {
    logger.error(`Kafka not reachable (${err.message}), retry in 10 s`);
    setTimeout(boot, 10000);
  }
})();
