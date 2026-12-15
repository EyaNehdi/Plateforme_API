const { trace } = require('@opentelemetry/api');
const { serviceName } = require('./index');

// One line per event: "2026-12-13T21:44:45.005Z WARN  catalog-service 403 mutation createProduct user=3"
function write(level, message) {
  // trace id of the request being handled, to find the same request in Jaeger
  const span = trace.getActiveSpan();
  const traceId = span ? ` trace=${span.spanContext().traceId}` : '';
  const line = `${new Date().toISOString()} ${level.padEnd(5)} ${serviceName} ${message}${traceId}`;
  if (level === 'ERROR') console.error(line);
  else if (process.env.NODE_ENV !== 'test') console.log(line);
}

module.exports = {
  info: (msg) => write('INFO', msg),
  warn: (msg) => write('WARN', msg),
  error: (msg) => write('ERROR', msg),
};
