const jwt = require('jsonwebtoken');

const key = () => Buffer.from(process.env.JWT_SECRET, 'base64');

function tokenFor(roles, { type = 'access', expiresIn = '15m', sub = '1' } = {}) {
  return jwt.sign({ sub, roles, token_type: type }, key(), { algorithm: 'HS256', expiresIn });
}

const bearer = (roles, options) => `Bearer ${tokenFor(roles, options)}`;

module.exports = { tokenFor, bearer };
