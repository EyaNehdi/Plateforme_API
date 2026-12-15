const productRepo = require('../repositories/productRepository');
const inventory = require('../clients/inventoryClient');
const orders = require('../clients/ordersClient');
const { HttpError } = require('../clients/http');
const { DependencyError } = require('../exceptions/ApiError');
const errors = require('../exceptions/errors');
const { toProduct, toDocument } = require('../dto/mappers');
const logger = require('../config/logger');
const outbox = require('../events/outbox');
const { productEvent, TOPIC } = require('../events/catalogEvents');

const MAX_LIMIT = 100;

function checkInput(input) {
  if (input.name !== undefined && !input.name.trim()) throw errors.badInput('name cannot be empty');
  if (input.category !== undefined && !input.category.trim()) throw errors.badInput('category cannot be empty');
  if (input.priceCents !== undefined && input.priceCents < 0) throw errors.badInput('priceCents must be >= 0');
  if (input.initialQuantity != null && input.initialQuantity < 0) throw errors.badInput('initialQuantity must be >= 0');
  if (input.attributes != null && (typeof input.attributes !== 'object' || Array.isArray(input.attributes))) {
    throw errors.badInput('attributes must be an object');
  }
}

// errors of the services we call, turned into GraphQL errors
function fromDependency(err) {
  if (err instanceof DependencyError) return errors.unavailable(err.details.dependency, err.message);
  if (err instanceof HttpError && err.status === 422) return errors.badInput(err.message);
  if (err instanceof HttpError && err.status === 409) return errors.conflict(err.message);
  return err;
}

async function list(filter = {}, limit = 50, offset = 0) {
  const docs = await productRepo.find(filter, { limit: Math.min(Math.max(limit, 1), MAX_LIMIT), offset: Math.max(offset, 0) });
  return docs.map(toProduct);
}

async function getOne(productId) {
  return toProduct(await productRepo.findById(productId));
}

async function getMany(productIds) {
  return (await productRepo.findByIds(productIds)).map(toProduct);
}

async function create(input) {
  checkInput(input);
  const productId = await productRepo.nextProductId();
  const doc = await productRepo.insert({
    product_id: productId,
    tags: [],
    description: null,
    attributes: {},
    ...toDocument(input),
    status: 'active',
    indexed_at: new Date(),
  });

  // the stock line must exist or the product could never be ordered: if inventory refuses
  // or is down, the product is removed again so both sides stay consistent
  try {
    await inventory.createStock(productId, input.warehouseId, input.initialQuantity ?? 0);
  } catch (err) {
    await productRepo.remove(productId);
    logger.warn(`product ${productId} rolled back, stock not created (${err.message})`);
    throw fromDependency(err);
  }
  await outbox.addEvent(TOPIC, productEvent('product_created', doc));
  logger.info(`product ${productId} created (${doc.name})`);
  return toProduct(doc);
}

async function update(productId, input) {
  checkInput(input);
  const fields = toDocument(input);
  if (Object.keys(fields).length === 0) throw errors.badInput('Nothing to update');
  const doc = await productRepo.update(productId, { ...fields, indexed_at: new Date() });
  if (!doc) throw errors.notFound(`Product ${productId} not found`);
  await outbox.addEvent(TOPIC, productEvent('product_updated', doc, Object.keys(fields)));
  logger.info(`product ${productId} updated (${Object.keys(fields).join(', ')})`);
  return toProduct(doc);
}

async function archive(productId) {
  const doc = await productRepo.update(productId, { status: 'inactive', indexed_at: new Date() });
  if (!doc) throw errors.notFound(`Product ${productId} not found`);
  await outbox.addEvent(TOPIC, productEvent('product_archived', doc));
  logger.info(`product ${productId} archived`);
  return toProduct(doc);
}

async function remove(productId) {
  if (!(await productRepo.findById(productId))) throw errors.notFound(`Product ${productId} not found`);
  try {
    if (await orders.wasOrdered(productId)) {
      throw errors.conflict(`Product ${productId} was already ordered: archive it instead of deleting it`);
    }
    await inventory.deleteStock(productId).catch((err) => {
      if (!(err instanceof HttpError && err.status === 404)) throw err;
    });
  } catch (err) {
    throw fromDependency(err);
  }
  await productRepo.remove(productId);
  logger.info(`product ${productId} deleted`);
  return true;
}

module.exports = { list, getOne, getMany, create, update, archive, remove };
