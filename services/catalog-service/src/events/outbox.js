const { getDb } = require('../config/mongo');

const outbox = () => getDb().collection('outbox');

// Same outbox as the PostgreSQL services, in a MongoDB collection. MongoDB runs as a single
// server here (no replica set, so no multi-document transaction): the event is written right
// after the product. A crash between the two writes would lose that one event; the catalog is
// also copied whole into the lakehouse, which covers it.
async function addEvent(topic, event) {
  await outbox().insertOne({ event_id: event.event_id, topic, event_key: event.key, event, published_at: null });
}

module.exports = { addEvent, outbox };
