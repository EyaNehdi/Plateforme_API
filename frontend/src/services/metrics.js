// Technical metrics read from Prometheus through the gateway (read-only routes
// /v1/platform/metrics/query and /v1/platform/metrics/alerts).
import { api } from "services/api";

export const TOOLS = [
  { label: "Grafana", href: "http://localhost:3006", hint: "tableaux de bord technique et ventes" },
  {
    label: "Prometheus",
    href: "http://localhost:9090/alerts",
    hint: "règles d'alerte et requêtes PromQL",
  },
  {
    label: "Jaeger",
    href: "http://localhost:16686",
    hint: "traces d'une commande de service en service",
  },
  {
    label: "Spark UI",
    href: "http://localhost:4040/StreamingQuery/",
    hint: "requêtes Structured Streaming",
  },
  { label: "Kafka UI", href: "http://localhost:8085", hint: "topics et messages" },
];

// Prometheus "service" label of each health-check key of services/health.js
export const PROM_SERVICE = {
  orders: "orders-service",
  inventory: "inventory-service",
  payments: "payment-service",
  catalog: "catalog-service",
  dashboard: "dashboard-api",
};

const HTTP = "http_server_request_duration_seconds";

async function query(expr) {
  const body = await api(`/platform/metrics/query?query=${encodeURIComponent(expr)}`);
  return body.data.result;
}

// { "orders-service": 1.2, ... } from a result grouped by one label
function byLabel(result, label) {
  return Object.fromEntries(result.map((r) => [r.metric[label], Number(r.value[1])]));
}

export async function loadMetrics() {
  const [rps, errors, p95, kafkaRate, lag, outbox, alerts] = await Promise.all([
    query(`sum by (service) (rate(${HTTP}_count[1m]))`),
    query(
      `sum by (service) (rate(${HTTP}_count{status=~"5.."}[5m])) / sum by (service) (rate(${HTTP}_count[5m]))`
    ),
    query(
      `histogram_quantile(0.95, sum by (service, le) (rate(${HTTP}_bucket{route!="unmatched"}[5m])))`
    ),
    query(`sum(rate(kafka_topic_partition_current_offset{topic!~"__.*"}[1m]))`),
    query("max(market_stream_kafka_lag)"),
    query("sum(outbox_pending_events)"),
    api("/platform/metrics/alerts"),
  ]);
  const scalar = (result) => (result.length ? Number(result[0].value[1]) : null);
  return {
    rps: byLabel(rps, "service"),
    errorRate: byLabel(errors, "service"),
    p95: byLabel(p95, "service"),
    kafkaPerSec: scalar(kafkaRate),
    streamLag: scalar(lag),
    outboxPending: scalar(outbox),
    alerts: alerts.data.alerts
      .filter((a) => a.state === "firing")
      .map((a) => ({
        name: a.labels.alertname,
        severity: a.labels.severity,
        summary: a.annotations.summary,
        since: new Date(a.activeAt),
      }))
      .sort((a, b) => b.since - a.since),
  };
}

// NaN when a service had no request in the window (0 / 0)
export const formatRate = (v) => (v == null || Number.isNaN(v) ? "-" : `${v.toFixed(1)} /s`);
export const formatMs = (s) => (s == null || Number.isNaN(s) ? "-" : `${Math.round(s * 1000)} ms`);
export const formatPct = (v) =>
  v == null || Number.isNaN(v) ? "-" : `${(v * 100).toFixed(v > 0 && v < 0.01 ? 2 : 1)} %`;
