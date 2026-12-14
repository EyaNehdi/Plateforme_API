// Figures for the overview screen.
// The streaming part (Kafka + Spark) will expose them on /v1/dashboard/*, see
// contracts/dashboard.v1.yaml. Until that API answers, the screen uses the
// orders-service figures (real data too, computed in SQL) and says so.
import { api } from "services/api";

const notDeployed = (err) => [404, 502, 503].includes(err.status);

export async function loadSummary() {
  try {
    return { source: "stream", ...(await api("/dashboard/summary")) };
  } catch (err) {
    if (!notDeployed(err)) throw err;
    const stats = await api("/orders/stats");
    return { source: "orders", ...stats };
  }
}

// null when the streaming alerts are not available yet
export async function loadAlerts() {
  try {
    return await api("/dashboard/alerts?limit=10");
  } catch (err) {
    if (notDeployed(err)) return null;
    throw err;
  }
}
