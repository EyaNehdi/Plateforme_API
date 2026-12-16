const { serviceName } = require('./config');

function write(level, message) {
  const line = `${new Date().toISOString()} ${level.padEnd(5)} ${serviceName} ${message}`;
  if (level === 'ERROR') console.error(line);
  else if (process.env.NODE_ENV !== 'test') console.log(line);
}

module.exports = {
  info: (msg) => write('INFO', msg),
  warn: (msg) => write('WARN', msg),
  error: (msg) => write('ERROR', msg),
};
