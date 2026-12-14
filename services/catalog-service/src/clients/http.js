const CircuitBreaker = require('opossum');
const client = require('prom-client');
const config = require('../config');
const logger = require('../config/logger');
const { register } = require('../observability/metrics');
const { DependencyError } = require('../exceptions/ApiError');

// Error answer of another service (4xx / 5xx)
class HttpError extends Error {
  constructor(status, body) {
    super(body?.message || `HTTP ${status}`);
    this.status = status;
    this.body = body;
  }
}

const STATE_VALUES = { closed: 0, half_open: 1, open: 2 };
const circuitState = new client.Gauge({
  name: 'circuit_breaker_state',
  help: 'State of the circuit breaker towards a service (0 closed, 1 half open, 2 open)',
  labelNames: ['dependency'],
  registers: [register],
});
const dependencyCalls = new client.Counter({
  name: 'dependency_calls_total',
  help: 'Calls to other services by result',
  labelNames: ['dependency', 'result'],
  registers: [register],
});

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// One attempt, with its own timeout
async function fetchJson(url, { method = 'GET', body, token, timeoutMs }) {
  const res = await fetch(url, {
    method,
    headers: {
      'Content-Type': 'application/json',
      ...(token && { Authorization: `Bearer ${token}` }),
    },
    body: body ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(timeoutMs),
  });
  const data = await res.json().catch(() => null);
  if (!res.ok) throw new HttpError(res.status, data);
  return data;
}

/*
 * Every call to another service goes through here:
 *   timeout         -> each attempt is aborted after timeoutMs
 *   retry           -> network errors and 5xx are retried (100 ms, 200 ms...), never 4xx
 *   circuit breaker -> after too many failures the service is not called for resetTimeoutMs
 *   bulkhead        -> at most maxConcurrent calls in flight, so one slow service
 *                      cannot hold every request of orders-service
 * Only calls that are safe to repeat go through here (all our targets are idempotent).
 */
function createDependency(name, options = config.resilience) {
  const breaker = new CircuitBreaker((attempt) => attempt(), {
    timeout: false, // fetchJson has its own timeout per attempt
    errorThresholdPercentage: options.errorThresholdPercent,
    volumeThreshold: options.volumeThreshold,
    rollingCountTimeout: options.windowMs,
    resetTimeout: options.resetTimeoutMs,
    capacity: options.maxConcurrent,
    // a business answer (404, 409, 422) means the service works: not a failure
    errorFilter: (err) => err instanceof HttpError && err.status < 500,
  });

  const setState = (state) => {
    circuitState.set({ dependency: name }, STATE_VALUES[state]);
    if (state !== 'closed') logger.warn(`circuit breaker towards ${name} is ${state}`);
    else logger.info(`circuit breaker towards ${name} is closed again`);
  };
  breaker.on('open', () => setState('open'));
  breaker.on('halfOpen', () => setState('half_open'));
  breaker.on('close', () => setState('closed'));
  circuitState.set({ dependency: name }, 0);

  async function call(url, request = {}) {
    for (let attempt = 0; ; attempt += 1) {
      try {
        const data = await breaker.fire(() => fetchJson(url, { timeoutMs: options.timeoutMs, ...request }));
        dependencyCalls.inc({ dependency: name, result: 'ok' });
        return data;
      } catch (err) {
        if (err instanceof HttpError && err.status < 500) {
          dependencyCalls.inc({ dependency: name, result: 'rejected' });
          throw err;
        }
        if (err.code === 'EOPENBREAKER' || err.code === 'ESEMLOCKED') {
          dependencyCalls.inc({ dependency: name, result: err.code === 'EOPENBREAKER' ? 'circuit_open' : 'bulkhead_full' });
          throw new DependencyError(name, err.code === 'EOPENBREAKER' ? 'circuit breaker open' : 'too many calls in flight');
        }
        if (attempt >= options.retries) {
          dependencyCalls.inc({ dependency: name, result: 'failed' });
          const reason = err.name === 'TimeoutError' ? `timeout after ${options.timeoutMs} ms` : err.message;
          logger.warn(`${name} failed after ${attempt + 1} attempt(s): ${reason}`);
          throw new DependencyError(name, reason);
        }
        await sleep(100 * 2 ** attempt);
      }
    }
  }

  function state() {
    if (breaker.opened) return 'open';
    if (breaker.halfOpen) return 'half_open';
    return 'closed';
  }

  return { name, call, state, breaker };
}

module.exports = { createDependency, fetchJson, HttpError };
