class ApiError extends Error {
  constructor(status, code, message, details = {}) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

// A service we depend on did not answer (down, timeout, circuit open, bulkhead full)
class DependencyError extends ApiError {
  constructor(dependency, reason) {
    super(503, 'service_unavailable', `${dependency} is unavailable (${reason})`, { dependency });
  }
}

const notFound = (message) => new ApiError(404, 'not_found', message);
const conflict = (code, message, details) => new ApiError(409, code, message, details);

module.exports = { ApiError, DependencyError, notFound, conflict };
