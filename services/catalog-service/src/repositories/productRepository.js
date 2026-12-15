const { getDb } = require('../config/mongo');

const catalog = () => getDb().collection('catalog');

function toQuery({ category, status, search } = {}) {
  const query = {};
  if (category) query.category = category;
  if (status) query.status = status;
  if (search) query.$text = { $search: search };
  return query;
}

async function find(filter, { limit, offset }) {
  const query = toQuery(filter);
  // with a text search the best matches come first, otherwise by product_id
  const cursor = query.$text
    ? catalog().find(query, { projection: { score: { $meta: 'textScore' } } }).sort({ score: { $meta: 'textScore' } })
    : catalog().find(query).sort({ product_id: 1 });
  return cursor.skip(offset).limit(limit).toArray();
}

const findById = (productId) => catalog().findOne({ product_id: productId });

const findByIds = (productIds) => catalog().find({ product_id: { $in: productIds } }).toArray();

// product_id comes from a counter, not from MongoDB: it is the key used by orders and inventory
async function nextProductId() {
  const counter = await getDb()
    .collection('counters')
    .findOneAndUpdate({ _id: 'product_id' }, { $inc: { seq: 1 } }, { upsert: true, returnDocument: 'after' });
  return counter.seq;
}

async function insert(doc) {
  await catalog().insertOne(doc);
  return doc;
}

const update = (productId, fields) =>
  catalog().findOneAndUpdate({ product_id: productId }, { $set: fields }, { returnDocument: 'after' });

async function remove(productId) {
  const { deletedCount } = await catalog().deleteOne({ product_id: productId });
  return deletedCount > 0;
}

module.exports = { find, findById, findByIds, nextProductId, insert, update, remove };
