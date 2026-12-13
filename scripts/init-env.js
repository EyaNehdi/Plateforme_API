// Creates every .env needed to run the project, with random passwords.
// Existing files are never overwritten.  Usage: node scripts/init-env.js
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const root = path.join(__dirname, '..');
const random = (bytes = 18) => crypto.randomBytes(bytes).toString('hex');

function readEnv(file) {
  if (!fs.existsSync(file)) return null;
  const values = {};
  for (const line of fs.readFileSync(file, 'utf8').split(/\r?\n/)) {
    const m = line.match(/^([A-Z0-9_]+)=(.*)$/);
    if (m) values[m[1]] = m[2];
  }
  return values;
}

function writeEnv(relative, values) {
  const file = path.join(root, relative);
  if (fs.existsSync(file)) {
    console.log(`kept     ${relative} (already exists)`);
    return;
  }
  const content = Object.entries(values).map(([k, v]) => `${k}=${v}`).join('\n');
  fs.writeFileSync(file, `${content}\n`);
  console.log(`created  ${relative}`);
}

// values already chosen on this PC are reused so every file stays consistent
const rootEnv = readEnv(path.join(root, '.env')) || {};
const authEnv = readEnv(path.join(root, 'services/auth-service/.env')) || {};
const keyOf = (name) => (authEnv.SERVICE_API_KEYS || '').split(',').map((s) => s.split(':')).find(([n]) => n === name)?.[1];

const db = {
  POSTGRES_USER: rootEnv.POSTGRES_USER || 'postgres',
  POSTGRES_PASSWORD: rootEnv.POSTGRES_PASSWORD || random(12),
  POSTGRES_DB: rootEnv.POSTGRES_DB || 'market',
  AUTH_DB_PASSWORD: rootEnv.AUTH_DB_PASSWORD || random(12),
  ORDERS_DB_PASSWORD: rootEnv.ORDERS_DB_PASSWORD || random(12),
  INVENTORY_DB_PASSWORD: rootEnv.INVENTORY_DB_PASSWORD || random(12),
  PAYMENTS_DB_PASSWORD: rootEnv.PAYMENTS_DB_PASSWORD || random(12),
  ADMIN_EMAIL: rootEnv.ADMIN_EMAIL || 'admin@market.local',
  ADMIN_PASSWORD: rootEnv.ADMIN_PASSWORD || random(8),
  DEMO_PASSWORD: rootEnv.DEMO_PASSWORD || random(8),
};
const jwtSecret = authEnv.JWT_SECRET || crypto.randomBytes(32).toString('base64');
const ordersKey = keyOf('orders-service') || random();
const dashboardKey = keyOf('dashboard-api') || random();

writeEnv('.env', db);
writeEnv('services/auth-service/.env', {
  DB_URL: 'jdbc:postgresql://localhost:5433/market',
  DB_USER: 'auth_svc',
  DB_PASSWORD: db.AUTH_DB_PASSWORD,
  JWT_SECRET: jwtSecret,
  SERVICE_API_KEYS: `orders-service:${ordersKey},dashboard-api:${dashboardKey}`,
});
writeEnv('services/orders-service/.env', {
  DB_USER: 'orders_svc',
  DB_PASSWORD: db.ORDERS_DB_PASSWORD,
  JWT_SECRET: jwtSecret,
  SERVICE_CLIENT_ID: 'orders-service',
  SERVICE_API_KEY: ordersKey,
});
writeEnv('services/inventory-service/.env', {
  DB_USER: 'inventory_svc',
  DB_PASSWORD: db.INVENTORY_DB_PASSWORD,
  JWT_SECRET: jwtSecret,
});
writeEnv('services/payment-service/.env', {
  DB_USER: 'payments_svc',
  DB_PASSWORD: db.PAYMENTS_DB_PASSWORD,
  JWT_SECRET: jwtSecret,
});

console.log(`\nadmin login: ${db.ADMIN_EMAIL} / password in .env (ADMIN_PASSWORD)`);
