// Calls to the other services with a service_account token (same flow as orders-service)
const config = require('./config');

let cached = null;

async function call(url, options = {}) {
  const res = await fetch(url, {
    ...options,
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    signal: AbortSignal.timeout(5000),
  });
  if (!res.ok) throw new Error(`${options.method || 'GET'} ${url} -> ${res.status}`);
  return res.json();
}

async function serviceToken() {
  if (cached && cached.expiresAt - 30000 > Date.now()) return cached.token;
  const data = await call(`${config.urls.auth}/v1/auth/service-token`, {
    method: 'POST',
    body: JSON.stringify({ clientId: config.serviceClientId, apiKey: config.serviceApiKey }),
  });
  cached = { token: data.accessToken, expiresAt: Date.now() + data.expiresIn * 1000 };
  return cached.token;
}

async function authed(url, options = {}) {
  const token = await serviceToken();
  return call(url, { ...options, headers: { Authorization: `Bearer ${token}` } });
}

const getOrder = (id) => authed(`${config.urls.orders}/v1/orders/${id}`);

// the order only has the customer name: the email comes from the customer list
async function getCustomer(id) {
  const customers = await authed(`${config.urls.orders}/v1/customers`);
  return customers.find((c) => Number(c.id) === Number(id));
}

async function getProductNames(productIds) {
  const query = 'query($ids: [Int!]!) { productsByIds(productIds: $ids) { productId name } }';
  const body = await authed(`${config.urls.catalog}/v1/graphql`, {
    method: 'POST',
    body: JSON.stringify({ query, variables: { ids: productIds.map(Number) } }),
  });
  return new Map((body.data?.productsByIds || []).map((p) => [p.productId, p.name]));
}

module.exports = { getOrder, getCustomer, getProductNames };
