const { MongoClient } = require('mongodb');
const config = require('./index');
const logger = require('./logger');

let client;
let db;

async function connect() {
  client = new MongoClient(config.mongoUrl, { serverSelectionTimeoutMS: 3000 });
  await client.connect();
  db = client.db(config.mongoDb);
  await ensureIndexes();
  logger.info(`connected to MongoDB, database ${config.mongoDb}`);
  return db;
}

// Same indexes as db/mongo-init, created again here in case the init script did not run
async function ensureIndexes() {
  const catalog = db.collection('catalog');
  await catalog.createIndex({ product_id: 1 }, { unique: true, name: 'product_id_unique' });
  await catalog.createIndex({ category: 1 }, { name: 'category' });
  await catalog.createIndex({ status: 1 }, { name: 'status' });
  await catalog.createIndex(
    { name: 'text', description: 'text' },
    { name: 'search_name_description', weights: { name: 3, description: 1 }, default_language: 'french' },
  );
  // events still to send to Kafka, oldest first (src/events/relay.js)
  await db.collection('outbox').createIndex({ published_at: 1, _id: 1 }, { name: 'pending' });
}

const getDb = () => db;

async function ping() {
  await db.command({ ping: 1 });
}

module.exports = { connect, getDb, ping };
