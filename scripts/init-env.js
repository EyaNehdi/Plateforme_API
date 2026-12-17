// Creates every .env needed to run the project, with random passwords.
// Existing values are never changed: only the missing keys are added.
// Usage: node scripts/init-env.js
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
  const lines = (entries) => entries.map(([k, v]) => `${k}=${v}`).join('\n');
  const existing = readEnv(file);
  if (!existing) {
    fs.writeFileSync(file, `${lines(Object.entries(values))}\n`);
    console.log(`created  ${relative}`);
    return;
  }
  const missing = Object.entries(values).filter(([k]) => !(k in existing));
  if (missing.length === 0) {
    console.log(`kept     ${relative}`);
    return;
  }
  const before = fs.readFileSync(file, 'utf8');
  const sep = before.endsWith('\n') || before === '' ? '' : '\n';
  fs.appendFileSync(file, `${sep}${lines(missing)}\n`);
  console.log(`updated  ${relative} (added ${missing.map(([k]) => k).join(', ')})`);
}

// SERVICE_API_KEYS is one line: a client missing from it is appended to that line
function addServiceKeys(relative, keys) {
  const file = path.join(root, relative);
  const content = fs.readFileSync(file, 'utf8');
  const current = readEnv(file).SERVICE_API_KEYS || '';
  const known = current.split(',').filter(Boolean).map((pair) => pair.split(':')[0]);
  const toAdd = Object.entries(keys).filter(([name]) => !known.includes(name));
  if (toAdd.length === 0) return;
  const value = [current, ...toAdd.map(([n, k]) => `${n}:${k}`)].filter(Boolean).join(',');
  fs.writeFileSync(file, content.replace(/^SERVICE_API_KEYS=.*$/m, `SERVICE_API_KEYS=${value}`));
  console.log(`updated  ${relative} (SERVICE_API_KEYS + ${toAdd.map(([n]) => n).join(', ')})`);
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
  MONGO_ROOT_USER: rootEnv.MONGO_ROOT_USER || 'root',
  MONGO_ROOT_PASSWORD: rootEnv.MONGO_ROOT_PASSWORD || random(12),
  CATALOG_DB_PASSWORD: rootEnv.CATALOG_DB_PASSWORD || random(12),
  ADMIN_EMAIL: rootEnv.ADMIN_EMAIL || 'admin@market.local',
  ADMIN_PASSWORD: rootEnv.ADMIN_PASSWORD || random(8),
  DEMO_PASSWORD: rootEnv.DEMO_PASSWORD || random(8),
  ANALYTICS_WRITER_PASSWORD: rootEnv.ANALYTICS_WRITER_PASSWORD || random(12),
  ANALYTICS_READER_PASSWORD: rootEnv.ANALYTICS_READER_PASSWORD || random(12),
  MINIO_ROOT_USER: rootEnv.MINIO_ROOT_USER || 'minio_admin',
  MINIO_ROOT_PASSWORD: rootEnv.MINIO_ROOT_PASSWORD || random(12),
  GRAFANA_ADMIN_PASSWORD: rootEnv.GRAFANA_ADMIN_PASSWORD || random(12),
  // batch lakehouse: read-only login on the service databases (PostgreSQL and MongoDB)
  LAKEHOUSE_READER_PASSWORD: rootEnv.LAKEHOUSE_READER_PASSWORD || random(12),
  // Spark's own MinIO account, limited to the lakehouse and checkpoints buckets
  MINIO_SPARK_PASSWORD: rootEnv.MINIO_SPARK_PASSWORD || random(12),
  // MinIO account of the PostgreSQL backups (ops/backup), backups bucket only
  MINIO_BACKUP_PASSWORD: rootEnv.MINIO_BACKUP_PASSWORD || random(12),
  // HMAC key that turns an email into a customer code in the staging zone. Changing it changes every code.
  PSEUDONYMISATION_KEY: rootEnv.PSEUDONYMISATION_KEY || random(32),
};
const jwtSecret = authEnv.JWT_SECRET || crypto.randomBytes(32).toString('base64');
const ordersKey = keyOf('orders-service') || random();
const catalogKey = keyOf('catalog-service') || random();
const dashboardKey = keyOf('dashboard-api') || random();
const notificationKey = keyOf('notification-service') || random();

writeEnv('.env', db);
writeEnv('services/auth-service/.env', {
  DB_URL: 'jdbc:postgresql://localhost:5433/market',
  DB_USER: 'auth_svc',
  DB_PASSWORD: db.AUTH_DB_PASSWORD,
  JWT_SECRET: jwtSecret,
  SERVICE_API_KEYS: `orders-service:${ordersKey},catalog-service:${catalogKey},dashboard-api:${dashboardKey},notification-service:${notificationKey}`,
});
addServiceKeys('services/auth-service/.env', {
  'orders-service': ordersKey,
  'catalog-service': catalogKey,
  'dashboard-api': dashboardKey,
  'notification-service': notificationKey,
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
writeEnv('services/dashboard-api/.env', {
  DB_USER: 'analytics_reader',
  DB_PASSWORD: db.ANALYTICS_READER_PASSWORD,
  JWT_SECRET: jwtSecret,
});
writeEnv('services/notification-service/.env', {
  SERVICE_CLIENT_ID: 'notification-service',
  SERVICE_API_KEY: notificationKey,
});
writeEnv('services/catalog-service/.env', {
  MONGO_URL: `mongodb://catalog_svc:${db.CATALOG_DB_PASSWORD}@localhost:27018/market?authSource=market`,
  JWT_SECRET: jwtSecret,
  SERVICE_CLIENT_ID: 'catalog-service',
  SERVICE_API_KEY: catalogKey,
});

console.log(`\nadmin login: ${db.ADMIN_EMAIL} / password in .env (ADMIN_PASSWORD)`);
