const client = require('prom-client');
const { register } = require('./metrics');
const repo = require('../repositories/analyticsRepository');

// The Spark progress listener writes one row per micro-batch in analytics.stream_progress,
// the lakehouse batch one row per step in analytics.batch_runs. These gauges expose them to
// Prometheus, read at scrape time.
const lag = new client.Gauge({
  name: 'market_stream_kafka_lag',
  help: 'Kafka messages not yet read by the Spark query, at its last micro-batch',
  labelNames: ['query'],
  registers: [register],
});
const rowsPerSec = new client.Gauge({
  name: 'market_stream_input_rows_per_second',
  help: 'Input rows per second of the last micro-batch',
  labelNames: ['query'],
  registers: [register],
});
const duration = new client.Gauge({
  name: 'market_stream_batch_duration_seconds',
  help: 'Duration of the last micro-batch',
  labelNames: ['query'],
  registers: [register],
});
const lastBatch = new client.Gauge({
  name: 'market_stream_last_batch_timestamp_seconds',
  help: 'Time of the last micro-batch (unix seconds)',
  labelNames: ['query'],
  registers: [register],
});

// Batch of the lakehouse (kafka/batch), journal analytics.batch_runs
const batchFailed = new client.Gauge({
  name: 'market_batch_last_run_failed',
  help: '1 when a step of the last batch run failed (quality gate included)',
  registers: [register],
});
const batchSuccess = new client.Gauge({
  name: 'market_batch_last_success_timestamp_seconds',
  help: 'End of the last complete batch run (unix seconds)',
  registers: [register],
});

async function refreshStream() {
  const rows = await repo.lastBatches();
  for (const r of rows) {
    const query = r.query_name;
    if (r.kafka_lag != null) lag.set({ query }, Number(r.kafka_lag));
    if (r.input_rows_per_sec != null) rowsPerSec.set({ query }, Number(r.input_rows_per_sec));
    if (r.batch_duration_ms != null) duration.set({ query }, Number(r.batch_duration_ms) / 1000);
    lastBatch.set({ query }, new Date(r.batch_ts).getTime() / 1000);
  }
}

async function refreshBatch() {
  const status = await repo.batchStatus();
  if (status && status.last_run_failed != null) batchFailed.set(status.last_run_failed ? 1 : 0);
  if (status && status.last_success_at) batchSuccess.set(new Date(status.last_success_at).getTime() / 1000);
}

// one failing read does not stop the other; if the database is down the previous values stay
// (/health reports the database)
async function refresh() {
  await Promise.allSettled([refreshStream(), refreshBatch()]);
}

// prom-client reads the gauges in parallel: they share one refresh per scrape
let pending = null;
function refreshOnce() {
  if (!pending) {
    pending = refresh().finally(() => {
      pending = null;
    });
  }
  return pending;
}
for (const gauge of [lag, rowsPerSec, duration, lastBatch, batchFailed, batchSuccess]) {
  gauge.collect = refreshOnce;
}

module.exports = { refresh };
