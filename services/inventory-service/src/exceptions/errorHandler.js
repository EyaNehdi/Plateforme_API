const { ApiError } = require('./ApiError');
const logger = require('../config/logger');

function notFoundRoute(req, res) {
  res.status(404).json({ error: 'not_found', message: `No route ${req.method} ${req.path}` });
}

// eslint-disable-next-line no-unused-vars
function errorHandler(err, req, res, next) {
  if (err instanceof ApiError) {
    return res.status(err.status).json({ error: err.code, message: err.message, ...err.details });
  }
  // thrown by express-openapi-validator when the request does not match the contract
  if (err.status && err.errors) {
    const first = err.errors[0] || {};
    const where = first.path ? `${first.path}: ` : '';
    return res.status(err.status).json({ error: 'bad_request', message: `${where}${first.message || err.message}` });
  }
  if (err.type === 'entity.parse.failed') {
    return res.status(400).json({ error: 'bad_request', message: 'Malformed JSON body' });
  }
  logger.error(`${req.method} ${req.originalUrl} failed: ${err.stack || err.message}`);
  return res.status(500).json({ error: 'internal_error', message: 'Unexpected error' });
}

module.exports = { errorHandler, notFoundRoute };
