const request = require('supertest');

jest.mock('../src/config/mongo', () => ({ connect: jest.fn(), getDb: jest.fn(), ping: jest.fn() }));
jest.mock('../src/repositories/productRepository');
jest.mock('../src/clients/inventoryClient');
jest.mock('../src/clients/ordersClient');
jest.mock('../src/events/outbox');

const productRepo = require('../src/repositories/productRepository');
const inventory = require('../src/clients/inventoryClient');
const orders = require('../src/clients/ordersClient');
const outbox = require('../src/events/outbox');
const { DependencyError } = require('../src/exceptions/ApiError');
const { createApp } = require('../src/app');
const { bearer } = require('./token');

let app;
let apollo;
beforeAll(async () => {
  ({ app, apollo } = await createApp());
});
afterAll(() => apollo.stop());

const doc = (overrides) => ({
  product_id: 5,
  name: 'T-shirt tournée 2027',
  category: 'Textile',
  price_cents: 2500,
  status: 'active',
  tags: ['merch'],
  description: null,
  attributes: { tailles: ['S', 'M'], couleur: 'noir' },
  indexed_at: new Date('2026-12-13T10:00:00Z'),
  ...overrides,
});

const gql = (query, variables, auth) => {
  const req = request(app).post('/v1/graphql').set('Content-Type', 'application/json');
  if (auth) req.set('Authorization', auth);
  return req.send({ query, variables });
};

const CREATE = `mutation($input: CreateProductInput!) { createProduct(input: $input) { productId name status attributes } }`;

beforeEach(() => {
  jest.resetAllMocks();
  productRepo.find.mockResolvedValue([doc()]);
  productRepo.findById.mockResolvedValue(doc());
  productRepo.nextProductId.mockResolvedValue(13);
  productRepo.insert.mockImplementation(async (d) => d);
  inventory.createStock.mockResolvedValue({});
  inventory.deleteStock.mockResolvedValue(null);
  orders.wasOrdered.mockResolvedValue(false);
});

describe('roles, checked on each operation', () => {
  test('no token -> UNAUTHENTICATED with HTTP 401', async () => {
    const res = await gql('{ products { productId } }');
    expect(res.status).toBe(401);
    expect(res.body.errors[0].extensions.code).toBe('UNAUTHENTICATED');
  });

  test('analyst can read the catalog', async () => {
    const res = await gql('{ products { productId name priceCents attributes } }', {}, bearer(['analyst']));
    expect(res.status).toBe(200);
    expect(res.body.data.products[0]).toEqual({
      productId: 5,
      name: 'T-shirt tournée 2027',
      priceCents: 2500,
      attributes: { tailles: ['S', 'M'], couleur: 'noir' },
    });
  });

  test('analyst cannot create a product -> FORBIDDEN 403', async () => {
    const res = await gql(CREATE, { input: { name: 'x', category: 'y', priceCents: 1 } }, bearer(['analyst']));
    expect(res.status).toBe(403);
    expect(res.body.errors[0].extensions.code).toBe('FORBIDDEN');
    expect(productRepo.insert).not.toHaveBeenCalled();
  });

  test('a field that is not in the schema is refused before any resolver runs', async () => {
    const res = await gql('{ products { productId stock } }', {}, bearer(['admin']));
    expect(res.status).toBe(400);
    expect(res.body.errors[0].extensions.code).toBe('GRAPHQL_VALIDATION_FAILED');
  });
});

describe('create', () => {
  test('catalog_manager creates a product and its stock line', async () => {
    const res = await gql(
      CREATE,
      { input: { name: 'Bob', category: 'Accessoires', priceCents: 2200, attributes: { couleur: 'vert' }, initialQuantity: 40, warehouseId: 2 } },
      bearer(['catalog_manager']),
    );
    expect(res.body.errors).toBeUndefined();
    expect(res.body.data.createProduct).toEqual({ productId: 13, name: 'Bob', status: 'active', attributes: { couleur: 'vert' } });
    expect(inventory.createStock).toHaveBeenCalledWith(13, 2, 40);
    expect(outbox.addEvent).toHaveBeenCalledWith('catalog.events', expect.objectContaining({ event_type: 'product_created', key: '13' }));
  });

  test('inventory down: the product is removed again and the error says why', async () => {
    inventory.createStock.mockRejectedValue(new DependencyError('inventory-service', 'circuit breaker open'));
    const res = await gql(CREATE, { input: { name: 'Bob', category: 'Accessoires', priceCents: 2200 } }, bearer(['admin']));

    expect(res.body.errors[0].extensions).toMatchObject({ code: 'SERVICE_UNAVAILABLE', dependency: 'inventory-service' });
    expect(productRepo.remove).toHaveBeenCalledWith(13);
    expect(outbox.addEvent).not.toHaveBeenCalled(); // rolled back: no product_created
  });

  test('negative price -> BAD_USER_INPUT', async () => {
    const res = await gql(CREATE, { input: { name: 'Bob', category: 'A', priceCents: -5 } }, bearer(['admin']));
    expect(res.body.errors[0].extensions.code).toBe('BAD_USER_INPUT');
    expect(productRepo.insert).not.toHaveBeenCalled();
  });
});

describe('update, archive, delete', () => {
  test('update only changes the given fields', async () => {
    productRepo.update.mockResolvedValue(doc({ price_cents: 2900 }));
    const res = await gql(
      'mutation { updateProduct(productId: 5, input: { priceCents: 2900 }) { priceCents name } }',
      {},
      bearer(['catalog_manager']),
    );
    expect(res.body.data.updateProduct).toEqual({ priceCents: 2900, name: 'T-shirt tournée 2027' });
    expect(productRepo.update).toHaveBeenCalledWith(5, expect.objectContaining({ price_cents: 2900 }));
    expect(productRepo.update.mock.calls[0][1]).not.toHaveProperty('name');
    const [, event] = outbox.addEvent.mock.calls[0];
    expect(event).toMatchObject({ event_type: 'product_updated', payload: { changed: ['price_cents'] } });
  });

  test('archive sets status inactive', async () => {
    productRepo.update.mockResolvedValue(doc({ status: 'inactive' }));
    const res = await gql('mutation { archiveProduct(productId: 5) { status } }', {}, bearer(['admin']));
    expect(res.body.data.archiveProduct.status).toBe('inactive');
    expect(outbox.addEvent).toHaveBeenCalledWith('catalog.events', expect.objectContaining({ event_type: 'product_archived' }));
  });

  test('an ordered product cannot be deleted -> CONFLICT', async () => {
    orders.wasOrdered.mockResolvedValue(true);
    const res = await gql('mutation { deleteProduct(productId: 5) }', {}, bearer(['admin']));
    expect(res.body.errors[0].extensions.code).toBe('CONFLICT');
    expect(res.body.errors[0].message).toContain('archive it');
    expect(productRepo.remove).not.toHaveBeenCalled();
  });

  test('a product never ordered is deleted with its stock line', async () => {
    productRepo.remove.mockResolvedValue(true);
    const res = await gql('mutation { deleteProduct(productId: 13) }', {}, bearer(['admin']));
    expect(res.body.data.deleteProduct).toBe(true);
    expect(inventory.deleteStock).toHaveBeenCalledWith(13);
  });

  test('unknown product -> NOT_FOUND', async () => {
    productRepo.update.mockResolvedValue(null);
    const res = await gql('mutation { archiveProduct(productId: 999) { status } }', {}, bearer(['admin']));
    expect(res.body.errors[0].extensions.code).toBe('NOT_FOUND');
  });
});

test('productsByIds for orders-service (service_account)', async () => {
  productRepo.findByIds.mockResolvedValue([doc(), doc({ product_id: 1, name: 'Fosse', price_cents: 6900 })]);
  const res = await gql('{ productsByIds(productIds: [5, 1]) { productId priceCents status } }', {}, bearer(['service_account']));
  expect(res.body.data.productsByIds).toHaveLength(2);
  expect(productRepo.findByIds).toHaveBeenCalledWith([5, 1]);
});
