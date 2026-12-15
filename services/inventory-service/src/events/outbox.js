const SCHEMA = 'inventory';

// Called inside the transaction that changes the data (db = client of withTransaction):
// the event is saved with the data or not at all. The relay sends it to Kafka afterwards.
async function addEvent(db, topic, event) {
  await db.query(
    `INSERT INTO ${SCHEMA}.outbox (event_id, topic, event_key, event) VALUES ($1, $2, $3, $4)`,
    [event.event_id, topic, event.key, event],
  );
}

module.exports = { addEvent, SCHEMA };
