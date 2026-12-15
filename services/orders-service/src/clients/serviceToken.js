const config = require('../config');
const { createDependency } = require('./http');

const auth = createDependency('auth-service');
let cached = null;

// Short service_account token, reused until 30 s before it expires
async function getServiceToken() {
  if (cached && cached.expiresAt - 30000 > Date.now()) return cached.token;
  const data = await auth.call(`${config.urls.auth}/v1/auth/service-token`, {
    method: 'POST',
    body: { clientId: config.serviceClientId, apiKey: config.serviceApiKey },
  });
  cached = { token: data.accessToken, expiresAt: Date.now() + data.expiresIn * 1000 };
  return cached.token;
}

module.exports = { getServiceToken, auth };
