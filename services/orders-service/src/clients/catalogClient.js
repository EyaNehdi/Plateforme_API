const config = require('../config');
const { createDependency, HttpError } = require('./http');
const { getServiceToken } = require('./serviceToken');

const catalog = createDependency('catalog-service');

const PRODUCTS_QUERY = `
  query OrderProducts($ids: [Int!]!) {
    productsByIds(productIds: $ids) { productId name category priceCents status }
  }`;

// Prices come from the catalog at the time of the order, never from the client
async function getProducts(productIds) {
  const data = await catalog.call(`${config.urls.catalog}/v1/graphql`, {
    method: 'POST',
    token: await getServiceToken(),
    body: { query: PRODUCTS_QUERY, variables: { ids: productIds } },
  });
  if (data?.errors?.length) {
    // a GraphQL error here is a contract problem, counted as a failure of the catalog
    throw new HttpError(502, { message: data.errors[0].message });
  }
  return data.data.productsByIds;
}

module.exports = { getProducts, catalog };
