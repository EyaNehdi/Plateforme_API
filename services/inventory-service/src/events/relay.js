const { Kafka, logLevel } = require('kafkajs');
const promClient = require('prom-client');
const { pool } = require('../config/db');
const { SCHEMA } = require('./outbox');
const config = require('../config');
const logger = require('../config/logger');
const { register } = require('../observability/metrics');

const BATCH_SIZE = 100;

// Read at each Prometheus scrape: events written in the outbox and not yet in Kafka.
// If the database does not answer, the last value is kept (the /health check reports the database).
new promClient.Gauge({
  name: 'outbox_pending_events',
  help: 'Events written in the outbox and not yet published to Kafka',
  registers: [register],
  async collect() {
    try {
      const { rows } = await pool.query(`SELECT count(*)::int AS n FROM ${SCHEMA}.outbox WHERE published_at IS NULL`);
      this.set(rows[0].n);
    } catch {
      // keep the previous value
    }
  },
});

// Messages grouped by topic, in outbox order (so in order for each partition key)
function toTopicMessages(rows) {
  const byTopic = new Map();
  for (const row of rows) {
    if (!byTopic.has(row.topic)) byTopic.set(row.topic, []);
    byTopic.get(row.topic).push({ key: row.event_key, value: JSON.stringify(row.event) });
  }
  return [...byTopic].map(([topic, messages]) => ({ topic, messages }));
}

// One pass: sends the oldest unsent events and marks them as sent. Returns how many were sent.
// If Kafka fails, the transaction is rolled back and the same rows are sent at the next pass.
// If the process dies between the send and the COMMIT, they are sent again with the same
// event_id: at-least-once, and the consumers drop the copies.
async function publishPending(producer) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const { rows } = await client.query(
      `SELECT id, topic, event_key, event FROM ${SCHEMA}.outbox
       WHERE published_at IS NULL
       ORDER BY id
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [BATCH_SIZE],
    );
    if (rows.length > 0) {
      await producer.sendBatch({ acks: -1, topicMessages: toTopicMessages(rows) });
      await client.query(`UPDATE ${SCHEMA}.outbox SET published_at = now() WHERE id = ANY($1::bigint[])`, [
        rows.map((r) => r.id),
      ]);
    }
    await client.query('COMMIT');
    return rows.length;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

// Runs in the background of the service. Kafka down = the events wait in the outbox,
// the service itself keeps working.
function startRelay() {
  if (config.kafka.brokers.length === 0) {
    logger.warn('KAFKA_BROKERS is empty: events stay in the outbox');
    return null;
  }
  const kafka = new Kafka({
    clientId: config.serviceName,
    brokers: config.kafka.brokers,
    logLevel: logLevel.NOTHING, // errors are logged below, once
    retry: { retries: 2 },
  });
  // idempotent producer: a retry inside kafkajs does not write the message twice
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
