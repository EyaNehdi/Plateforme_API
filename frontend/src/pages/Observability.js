import { useEffect, useRef, useState } from "react";
import {
  Alert,
  Box,
  Link,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  Typography,
} from "@mui/material";
import { checkAll, HEALTH_LABEL } from "services/health";
import {
  formatMs,
  formatPct,
  formatRate,
  loadMetrics,
  PROM_SERVICE,
  TOOLS,
} from "services/metrics";
import usePolling from "hooks/usePolling";
import PageHeader from "components/PageHeader";
import LiveBadge from "components/LiveBadge";
import Panel from "components/Panel";
import StatusChip from "components/StatusChip";
import { colors, mono } from "theme";

const COLOR = { ok: colors.mint, degraded: colors.amber, down: colors.red };
// same rule as dashboard-api /v1/dashboard/stream
const MAX_STREAM_LAG = 1000;

function pipelineState(m) {
  if (!m) return { state: "down", details: "Prometheus ne répond pas" };
  if (m.kafkaPerSec === null) return { state: "down", details: "Kafka n'est plus mesuré" };
  const late = m.streamLag !== null && m.streamLag > MAX_STREAM_LAG;
  const waiting = m.outboxPending > 0;
  return {
    state: late || m.outboxPending > 100 ? "degraded" : "ok",
    details: [
      `${m.kafkaPerSec.toFixed(1)} msg/s dans Kafka`,
      `retard Spark ${m.streamLag ?? "-"} msg`,
      waiting ? `${m.outboxPending} en attente dans les outbox` : "outbox vides",
    ].join(" · "),
  };
}

export default function Observability() {
  const health = usePolling(checkAll, 3000);
  const metrics = usePolling(loadMetrics, 10000);
  const m = metrics.data;
  const pipeline = pipelineState(metrics.error ? null : m);
  const previous = useRef({});
  const [events, setEvents] = useState([]);

  // keep a log of every change of state, so a stopped service shows up as an event
  useEffect(() => {
    if (!health.data) return;
    const changes = health.data
      .filter((s) => previous.current[s.key] && previous.current[s.key] !== s.state)
      .map((s) => ({
        at: new Date(),
        label: s.label,
        from: previous.current[s.key],
        to: s.state,
      }));
    health.data.forEach((s) => {
      previous.current[s.key] = s.state;
    });
    if (changes.length) setEvents((list) => [...changes, ...list].slice(0, 20));
  }, [health.data]);

  const degraded = (health.data || []).filter((s) => s.state !== "ok");

  return (
    <>
      <PageHeader
        title="Santé de la plateforme"
        subtitle="Santé interrogée toutes les 3 s via la gateway, métriques lues dans Prometheus toutes les 10 s"
        right={<LiveBadge updatedAt={health.updatedAt} error={health.error} />}
      />

      {degraded.length > 0 && (
        <Alert severity="error" sx={{ mb: 2 }}>
          {degraded.map((s) => `${s.label} : ${HEALTH_LABEL[s.state].label}`).join(" · ")}
        </Alert>
      )}

      <Panel title="Services" sx={{ mb: 2 }}>
        <Table size="small">
          <TableHead>
            <TableRow>
              <TableCell>Service</TableCell>
              <TableCell align="right">Temps de réponse</TableCell>
              <TableCell align="right">Requêtes</TableCell>
              <TableCell align="right">p95 (5 min)</TableCell>
              <TableCell align="right">Erreurs 5xx</TableCell>
              <TableCell>Détail</TableCell>
              <TableCell>Statut</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {health.data?.map((s) => (
              <TableRow key={s.key}>
                <TableCell>
                  <Box sx={{ display: "flex", alignItems: "center", gap: 1 }}>
                    <Box
                      sx={{ width: 8, height: 8, borderRadius: "50%", bgcolor: COLOR[s.state] }}
                    />
                    {s.label}
                  </Box>
                </TableCell>
                <TableCell align="right" sx={mono}>
                  {s.latencyMs !== null ? `${s.latencyMs} ms` : "-"}
                </TableCell>
                <TableCell align="right" sx={mono}>
                  {formatRate(m?.rps[PROM_SERVICE[s.key]])}
                </TableCell>
                <TableCell align="right" sx={mono}>
                  {formatMs(m?.p95[PROM_SERVICE[s.key]])}
                </TableCell>
                <TableCell align="right" sx={mono}>
                  {formatPct(m?.errorRate[PROM_SERVICE[s.key]])}
                </TableCell>
                <TableCell>
                  <Typography variant="caption" color="text.secondary">
                    {s.details}
                  </Typography>
                </TableCell>
                <TableCell>
                  <StatusChip {...HEALTH_LABEL[s.state]} />
                </TableCell>
              </TableRow>
            ))}
            <TableRow>
              <TableCell>
                <Box sx={{ display: "flex", alignItems: "center", gap: 1 }}>
                  <Box
                    sx={{
                      width: 8,
                      height: 8,
                      borderRadius: "50%",
                      bgcolor: COLOR[pipeline.state],
                    }}
                  />
                  Pipeline Kafka → Spark
                </Box>
              </TableCell>
              <TableCell align="right">-</TableCell>
              <TableCell align="right" sx={mono}>
                {m?.kafkaPerSec != null ? `${m.kafkaPerSec.toFixed(1)} msg/s` : "-"}
              </TableCell>
              <TableCell align="right">-</TableCell>
              <TableCell align="right">-</TableCell>
              <TableCell>
                <Typography variant="caption" color="text.secondary">
                  {pipeline.details}
                </Typography>
              </TableCell>
              <TableCell>
                <StatusChip {...HEALTH_LABEL[pipeline.state]} />
              </TableCell>
            </TableRow>
          </TableBody>
        </Table>
      </Panel>

      <Panel
        title={`Alertes Prometheus (${m ? m.alerts.length : "-"})`}
        action={<LiveBadge updatedAt={metrics.updatedAt} error={metrics.error} />}
        sx={{ mb: 2 }}
      >
        {metrics.error && (
          <Typography variant="body2" color="error">
            Prometheus injoignable : {metrics.error.message}
          </Typography>
        )}
        {m && m.alerts.length === 0 && (
          <Typography variant="body2" color="text.secondary">
            Aucune alerte en cours. Les règles sont dans observability/prometheus/alerts.yml
            (service coupé, erreurs 5xx, latence, circuit ouvert, Kafka, outbox, retard Spark).
          </Typography>
        )}
        {m?.alerts.map((a) => (
          <Box
            key={`${a.name}-${a.summary}`}
            sx={{ display: "flex", alignItems: "center", gap: 1.5, mb: 0.75 }}
          >
            <StatusChip label={a.name} tone={a.severity === "critical" ? "red" : "orange"} />
            <Typography variant="body2">{a.summary}</Typography>
            <Typography variant="caption" color="text.secondary" sx={mono}>
              depuis {a.since.toLocaleTimeString("fr-FR")}
            </Typography>
          </Box>
        ))}
      </Panel>

      <Box sx={{ display: "grid", gridTemplateColumns: { md: "1fr 1fr" }, gap: 2 }}>
        <Panel title="Historique">
          {events.length === 0 && (
            <Typography variant="body2" color="text.secondary">
              Rien n&apos;a bougé depuis que la page est ouverte. Pour tester, coupe un service
              (docker stop payment-service) et regarde-le tomber ici.
            </Typography>
          )}
          {events.map((e) => (
            <Typography key={`${e.at.getTime()}-${e.label}`} variant="body2" sx={{ mb: 0.5 }}>
              <span style={mono}>{e.at.toLocaleTimeString("fr-FR")}</span> - {e.label} :{" "}
              {HEALTH_LABEL[e.from].label} → <strong>{HEALTH_LABEL[e.to].label}</strong>
            </Typography>
          ))}
        </Panel>
        <Panel title="Outils">
          {TOOLS.map((t) => (
            <Typography key={t.label} variant="body2" sx={{ mb: 0.75 }}>
              <Link href={t.href} target="_blank" rel="noreferrer">
                {t.label}
              </Link>{" "}
              <Typography component="span" variant="caption" color="text.secondary">
                {t.hint}
              </Typography>
            </Typography>
          ))}
          <Typography variant="caption" color="text.secondary">
            Chaque ligne de log d&apos;une requête porte son trace=… : on la colle dans Jaeger pour
            voir tout le parcours.
          </Typography>
        </Panel>
      </Box>
    </>
  );
}
