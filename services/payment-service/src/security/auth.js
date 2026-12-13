const jwt = require('jsonwebtoken');
const config = require('../config');
const logger = require('../config/logger');
const { ApiError } = require('../exceptions/ApiError');

let key;
const signingKey = () => (key ??= Buffer.from(config.jwtSecret, 'base64'));

// The gateway already checked the token, but services are also called directly by other services
function authenticate(req, res, next) {
  const header = req.get('authorization') || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : null;
  try {
    if (!token) throw new Error('no token');
    const claims = jwt.verify(token, signingKey(), { algorithms: ['HS256'] });
    if (claims.token_type !== 'access') throw new Error('not an access token');
    req.user = { id: claims.sub, roles: Array.isArray(claims.roles) ? claims.roles : [] };
    return next();
  } catch {
    logger.warn(`401 ${req.method} ${req.originalUrl} user=anonymous`);
    return next(new ApiError(401, 'unauthorized', 'Missing, invalid or expired token'));
  }
}

function requireRole(...allowed) {
  return (req, res, next) => {
    if (req.user && req.user.roles.some((role) => allowed.includes(role))) return next();
    logger.warn(`403 ${req.method} ${req.originalUrl} user=${req.user?.id} roles=[${req.user?.roles}]`);
    return next(new ApiError(403, 'forbidden', 'Your role does not allow this action'));
  };
}

module.exports = { authenticate, requireRole };
