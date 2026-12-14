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
import usePolling from "hooks/usePolling";
import PageHeader from "components/PageHeader";
import LiveBadge from "components/LiveBadge";
import Panel from "components/Panel";
import StatusChip from "components/StatusChip";
import { colors, mono } from "theme";

const COLOR = { ok: colors.mint, degraded: colors.amber, down: colors.red };

export default function Observability() {
  const health = usePolling(checkAll, 3000);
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
        subtitle="On interroge chaque service toutes les 3 secondes en passant par la gateway"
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
                  <Box sx={{ width: 8, height: 8, borderRadius: "50%", bgcolor: colors.muted }} />
                  Pipeline Kafka (clickstream)
                </Box>
              </TableCell>
              <TableCell align="right">-</TableCell>
              <TableCell>
                <Typography variant="caption" color="text.secondary">
                  débit et retard : à suivre dans Grafana
                </Typography>
              </TableCell>
              <TableCell>
                <StatusChip label="Pas encore branché" tone="grey" />
              </TableCell>
            </TableRow>
          </TableBody>
        </Table>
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
        <Panel title="Métriques">
          <Typography variant="body2" color="text.secondary">
            Chaque service publie ses métriques Prometheus sur /metrics (temps de réponse, erreurs,
            circuit breakers). Par exemple{" "}
            <Link href="http://localhost:3001/metrics" target="_blank" rel="noreferrer">
              orders-service
            </Link>
            .
          </Typography>
        </Panel>
      </Box>
    </>
  );
}
