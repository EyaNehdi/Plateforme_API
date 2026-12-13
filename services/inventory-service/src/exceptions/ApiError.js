class ApiError extends Error {
  constructor(status, code, message, details = {}) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

const notFound = (message) => new ApiError(404, 'not_found', message);
const conflict = (code, message, details) => new ApiError(409, code, message, details);

module.exports = { ApiError, notFound, conflict };
