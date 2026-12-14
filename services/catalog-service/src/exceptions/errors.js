const { GraphQLError } = require('graphql');

// GraphQL answers 200 with an "errors" list; extensions.code says what went wrong
// and extensions.http sets the HTTP status when the whole request fails.
function gqlError(code, message, status, extra = {}) {
  return new GraphQLError(message, { extensions: { code, http: { status }, ...extra } });
}

module.exports = {
  unauthenticated: () => gqlError('UNAUTHENTICATED', 'Missing, invalid or expired token', 401),
  forbidden: () => gqlError('FORBIDDEN', 'Your role does not allow this action', 403),
  notFound: (message) => gqlError('NOT_FOUND', message, 404),
  conflict: (message) => gqlError('CONFLICT', message, 409),
  badInput: (message) => gqlError('BAD_USER_INPUT', message, 400),
  unavailable: (dependency, message) => gqlError('SERVICE_UNAVAILABLE', message, 503, { dependency }),
};
