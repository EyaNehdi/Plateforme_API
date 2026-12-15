const { randomUUID } = require('crypto');
const { serviceName } = require('../config');

// Common envelope of every Kafka event (kafka/contracts/events/envelope.schema.json).
// event_id is created once, when the event is written to the outbox: if the relay sends it
// twice, both copies have the same event_id and Spark keeps only one.
function envelope(eventType, key, payload) {
  return {
    event_id: randomUUID(),
    event_type: eventType,
    event_version: 1,
    occurred_at: new Date().toISOString(), // UTC with a Z, read by Spark as the event time
    source: serviceName,
    key: String(key),
    payload,
  };
}

module.exports = { envelope };
