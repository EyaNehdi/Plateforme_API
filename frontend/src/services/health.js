import { API_URL, api } from "services/api";

// /health of every service, through the gateway (/v1/platform/health/<name>)
export const SERVICES = [
  { key: "gateway", label: "API Gateway" },
  { key: "auth", label: "Service Auth" },
  { key: "orders", label: "Service Commandes" },
  { key: "inventory", label: "Service Stock" },
  { key: "payments", label: "Service Paiement" },
  { key: "catalog", label: "Service Catalogue" },
  { key: "dashboard", label: "API Dashboard (Spark)" },
];

// a service that does not answer within this time is shown as down
const TIMEOUT_MS = 4000;

async function call(key) {
  if (key === "gateway") {
    const res = await fetch(API_URL.replace("/v1", "/health"), {
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  }
  // auth-service has no /health of its own: /auth/me answers only if it is up
  if (key === "auth") {
    await api("/auth/me", { timeoutMs: TIMEOUT_MS });
    return { status: "ok" };
  }
  return api(`/platform/health/${key}`, { timeoutMs: TIMEOUT_MS });
}

async function check(service) {
  const start = performance.now();
  try {
    const body = await call(service.key);
    const openCircuits = Object.entries(body.circuits || {})
      .filter(([, state]) => state !== "closed")
      .map(([name, state]) => `${name} : ${state}`);
    return {
      ...service,
      latencyMs: Math.round(performance.now() - start),
      state: body.status === "ok" && openCircuits.length === 0 ? "ok" : "degraded",
      details: openCircuits.join(", ") || (body.status !== "ok" ? JSON.stringify(body.checks) : ""),
    };
  } catch (err) {
    return {
      ...service,
      latencyMs: null,
      state: "down",
      details: err.message,
    };
  }
}

export const checkAll = () => Promise.all(SERVICES.map(check));

export const HEALTH_LABEL = {
  ok: { label: "OK", tone: "green" },
  degraded: { label: "Dégradé", tone: "orange" },
  down: { label: "Coupé", tone: "red" },
};
