const jwt = require('jsonwebtoken');
const config = require('../config');
const logger = require('../config/logger');
const errors = require('../exceptions/errors');

let key;
const signingKey = () => (key ??= Buffer.from(config.jwtSecret, 'base64'));

// Called once per request to build the GraphQL context: no user if the token is missing or bad
function userFromRequest(req) {
  const header = req.get('authorization') || '';
  if (!header.startsWith('Bearer ')) return null;
  try {
    const claims = jwt.verify(header.slice(7), signingKey(), { algorithms: ['HS256'] });
    if (claims.token_type !== 'access') return null;
    return { id: claims.sub, roles: Array.isArray(claims.roles) ? claims.roles : [] };
  } catch {
    return null;
  }
}

// Checked inside every query and mutation, not only at the entrance
function requireRole(context, operation, allowed) {
  const { user } = context;
  if (!user) {
    logger.warn(`401 ${operation} user=anonymous`);
    throw errors.unauthenticated();
  }
  if (!user.roles.some((role) => allowed.includes(role))) {
    logger.warn(`403 ${operation} user=${user.id} roles=[${user.roles}]`);
    throw errors.forbidden();
  }
  return user;
}

const READERS = ['admin', 'catalog_manager', 'analyst', 'logistics', 'service_account'];
const WRITERS = ['admin', 'catalog_manager'];

module.exports = { userFromRequest, requireRole, READERS, WRITERS };
