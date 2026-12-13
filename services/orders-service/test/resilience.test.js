const http = require('http');
const { createDependency, HttpError } = require('../src/clients/http');
const { DependencyError } = require('../src/exceptions/ApiError');

// fake service whose behaviour each test chooses
let behaviour;
let hits;
let server;
let url;

beforeAll(async () => {
  server = http.createServer((req, res) => {
    hits += 1;
    behaviour(req, res);
  });
  await new Promise((resolve) => server.listen(0, resolve));
  url = `http://127.0.0.1:${server.address().port}/v1/thing`;
});
afterAll(() => new Promise((resolve) => server.close(resolve)));
beforeEach(() => {
  hits = 0;
});

const reply = (status, body) => (req, res) => {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(body));
};

const options = {
  timeoutMs: 200,
  retries: 2,
  maxConcurrent: 2,
  errorThresholdPercent: 50,
  volumeThreshold: 3,
  windowMs: 10000,
  resetTimeoutMs: 300,
};

test('retries a 500 then succeeds', async () => {
  let calls = 0;
  behaviour = (req, res) => (++calls < 2 ? reply(500, {})(req, res) : reply(200, { ok: true })(req, res));
  const dep = createDependency('flaky', options);

  await expect(dep.call(url)).resolves.toEqual({ ok: true });
  expect(hits).toBe(2);
});

test('does not retry a business error (409)', async () => {
  behaviour = reply(409, { error: 'insufficient_stock', message: 'no' });
  const dep = createDependency('business', options);

  await expect(dep.call(url)).rejects.toBeInstanceOf(HttpError);
  expect(hits).toBe(1);
  expect(dep.state()).toBe('closed');
});

test('timeout: each attempt is aborted, then 503', async () => {
  behaviour = (req, res) => setTimeout(() => reply(200, {})(req, res), 1000);
  const dep = createDependency('slow', { ...options, retries: 1 });

  const started = Date.now();
  await expect(dep.call(url)).rejects.toMatchObject({ status: 503, message: expect.stringContaining('timeout') });
  expect(Date.now() - started).toBeLessThan(900);
});

test('circuit opens after repeated failures, calls fail fast, then closes again', async () => {
  behaviour = reply(500, {});
  const dep = createDependency('down', { ...options, retries: 0 });

  for (let i = 0; i < 3; i += 1) await dep.call(url).catch(() => {});
  expect(dep.state()).toBe('open');

  const hitsBefore = hits;
  await expect(dep.call(url)).rejects.toMatchObject({ message: expect.stringContaining('circuit breaker open') });
  expect(hits).toBe(hitsBefore); // the service was not even called

  behaviour = reply(200, { ok: true });
  await new Promise((r) => setTimeout(r, 350));
  await expect(dep.call(url)).resolves.toEqual({ ok: true });
  expect(dep.state()).toBe('closed');
});

test('bulkhead: calls above maxConcurrent are rejected at once', async () => {
  behaviour = (req, res) => setTimeout(() => reply(200, {})(req, res), 100);
  const dep = createDependency('busy', options);

  const results = await Promise.allSettled([dep.call(url), dep.call(url), dep.call(url)]);
  const rejected = results.filter((r) => r.status === 'rejected');
  expect(rejected).toHaveLength(1);
  expect(rejected[0].reason).toBeInstanceOf(DependencyError);
  expect(rejected[0].reason.message).toContain('too many calls');
});
