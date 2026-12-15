const { Kafka, logLevel } = require('kafkajs');
const promClient = require('prom-client');
const { outbox } = require('./outbox');
const config = require('../config');
const logger = require('../config/logger');
const { register } = require('../observability/metrics');

const BATCH_SIZE = 100;

// Read at each Prometheus scrape: events written in the outbox and not yet in Kafka
new promClient.Gauge({
  name: 'outbox_pending_events',
  help: 'Events written in the outbox and not yet published to Kafka',
  registers: [register],
  async collect() {
    try {
      this.set(await outbox().countDocuments({ published_at: null }));
    } catch {
      // Mongo not reachable: keep the previous value
    }
  },
});

// Messages grouped by topic, in outbox order
function toTopicMessages(docs) {
  const byTopic = new Map();
  for (const doc of docs) {
    if (!byTopic.has(doc.topic)) byTopic.set(doc.topic, []);
    byTopic.get(doc.topic).push({ key: doc.event_key, value: JSON.stringify(doc.event) });
  }
  return [...byTopic].map(([topic, messages]) => ({ topic, messages }));
}

// One pass: sends the oldest unsent events, then marks them as sent. If the process dies
// in between, they are sent again with the same event_id (at-least-once, copies dropped downstream).
async function publishPending(producer) {
  const docs = await outbox().find({ published_at: null }).sort({ _id: 1 }).limit(BATCH_SIZE).toArray();
  if (docs.length === 0) return 0;
  await producer.sendBatch({ acks: -1, topicMessages: toTopicMessages(docs) });
  await outbox().updateMany({ _id: { $in: docs.map((d) => d._id) } }, { $set: { published_at: new Date() } });
  return docs.length;
}

// Runs in the background. Kafka down = the events wait in the outbox, the catalog keeps working.
function startRelay() {
  if (config.kafka.brokers.length === 0) {
    logger.warn('KAFKA_BROKERS is empty: events stay in the outbox');
    return null;
  }
  const kafka = new Kafka({
    clientId: config.serviceName,
    brokers: config.kafka.brokers,
    logLevel: logLevel.NOTHING,
    retry: { retries: 2 },
  });
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  let connected = false;
  let running = false;
  let lastError = null;

  async function tick() {
    if (running) return;
    running = true;
    try {
      if (!connected) {
        await producer.connect();
        connected = true;
      }
      let sent;
      do {
        sent = await publishPending(producer);
      } while (sent === BATCH_SIZE);
      if (lastError !== '') logger.info(`outbox relay connected to Kafka (${config.kafka.brokers.join(',')})`);
      lastError = '';
    } catch (err) {
      if (err.message !== lastError) logger.warn(`outbox relay: ${err.message}, retrying`);
      lastError = err.message;
      if (connected) {
        connected = false;
        await producer.disconnect().catch(() => {});
      }
    } finally {
      running = false;
    }
  }

  const timer = setInterval(tick, config.kafka.relayMs);
  timer.unref();
  return {
    tick,
    async stop() {
      clearInterval(timer);
      await producer.disconnect().catch(() => {});
    },
  };
}

module.exports = { startRelay, publishPending, toTopicMessages };
