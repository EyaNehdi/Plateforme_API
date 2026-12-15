import { useCallback } from "react";
import {
  Alert,
  Box,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  Typography,
} from "@mui/material";
import { api, euros } from "services/api";
import { loadAlerts, loadSummary } from "services/dashboard";
import { listProducts, nameMap } from "services/catalog";
import { checkAll, HEALTH_LABEL } from "services/health";
import usePolling from "hooks/usePolling";
import PageHeader from "components/PageHeader";
import LiveBadge from "components/LiveBadge";
import Panel from "components/Panel";
import KpiCard from "components/KpiCard";
import HourBars from "components/HourBars";
import StatusChip from "components/StatusChip";
import ErrorNote from "components/ErrorNote";
import { CRITICAL, WATCH, stockLevel } from "utils/stock";
import { colors, mono } from "theme";

const SEVERITY_COLOR = { critical: colors.red, warning: colors.amber, info: colors.blue };

function trend(today, yesterday) {
  if (!yesterday) return { text: "rien hier pour comparer", color: "text.secondary" };
  const pct = ((today - yesterday) / yesterday) * 100;
  return {
    text: `${pct >= 0 ? "+" : ""}${pct.toFixed(0)} % par rapport à hier`,
    color: pct >= 0 ? "success.main" : "warning.main",
  };
}

function minutesAgo(date) {
  const min = Math.round((Date.now() - new Date(date).getTime()) / 60000);
  return min < 1 ? "à l'instant" : `il y a ${min} min`;
}

export default function Overview() {
  const summary = usePolling(loadSummary, 5000);
  const alerts = usePolling(loadAlerts, 5000);
  const health = usePolling(checkAll, 10000);
  const stock = usePolling(
    useCallback(async () => {
      const [lines, products] = await Promise.all([
        api("/stock"),
        listProducts({ status: "active" }),
      ]);
      const names = nameMap(products);
      const active = lines.filter((l) => names[l.productId]);
      return {
        rupture: active.filter((l) => l.quantity === 0).length,
        critical: active.filter((l) => l.quantity <= CRITICAL).length,
        total: active.length,
        tension: active
          .filter((l) => l.quantity <= WATCH)
          .sort((a, b) => a.quantity - b.quantity)
          .map((l) => ({ ...l, name: names[l.productId] })),
      };
    }, []),
    10000
  );

  const s = summary.data;
  const fromStream = s?.source === "stream";

  return (
    <>
      <PageHeader
        title="Ce soir en direct"
        subtitle={
          s
            ? fromStream
              ? "Chiffres calculés en continu par le flux Kafka / Spark"
              : "Chiffres tirés de la base des commandes, en attendant le flux Kafka"
            : "On récupère les chiffres..."
        }
        right={<LiveBadge updatedAt={summary.updatedAt} error={summary.error} />}
      />
      <ErrorNote error={summary.error} />

      <Box sx={{ display: "flex", gap: 2, mb: 2, flexWrap: "wrap" }}>
        <KpiCard
          label="Commandes du jour"
          value={s ? s.ordersCount.toLocaleString("fr-FR") : "-"}
          note={s && trend(s.ordersCount, s.yesterday?.ordersCount).text}
          noteColor={s && trend(s.ordersCount, s.yesterday?.ordersCount).color}
        />
        <KpiCard
          label="Chiffre d'affaires"
          accent={colors.amber}
          value={s ? euros(s.revenueCents) : "-"}
          note={s && trend(s.revenueCents, s.yesterday?.revenueCents).text}
          noteColor={s && trend(s.revenueCents, s.yesterday?.revenueCents).color}
        />
        <KpiCard
          label="Panier moyen"
          accent={colors.mint}
          value={s ? euros(s.averageBasketCents) : "-"}
          note={s ? `${s.paidCount} payée(s), ${s.paymentFailedCount} refusée(s)` : ""}
        />
        <KpiCard
          label="Produits en rupture"
          accent={colors.blue}
          value={
            stock.data
              ? `${((stock.data.rupture / Math.max(1, stock.data.total)) * 100).toFixed(1)} %`
              : "-"
          }
          note={stock.data ? `${stock.data.critical} presque épuisé(s)` : ""}
          noteColor="warning.main"
        />
      </Box>

      <Box sx={{ display: "grid", gridTemplateColumns: { md: "2fr 1fr" }, gap: 2 }}>
        <Box sx={{ display: "flex", flexDirection: "column", gap: 2 }}>
          <Panel title="Commandes heure par heure">
            {s ? <HourBars hours={s.byHour} /> : <Typography color="text.secondary">-</Typography>}
          </Panel>

          <Panel title="Ça part vite">
            <ErrorNote error={stock.error} />
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Produit</TableCell>
                  <TableCell align="right">Restant</TableCell>
                  <TableCell align="right">Réservé</TableCell>
                  <TableCell>État</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {stock.data?.tension.map((l) => (
                  <TableRow key={l.productId}>
                    <TableCell>{l.name}</TableCell>
                    <TableCell align="right" sx={mono}>
                      {l.quantity}
                    </TableCell>
                    <TableCell align="right" sx={mono}>
                      {l.reserved}
                    </TableCell>
                    <TableCell>
                      <StatusChip {...stockLevel(l.quantity)} />
                    </TableCell>
                  </TableRow>
                ))}
                {stock.data?.tension.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={4}>Rien sous les {WATCH} unités, tout va bien.</TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </Panel>
        </Box>

        <Box sx={{ display: "flex", flexDirection: "column", gap: 2 }}>
          <Panel title="Alertes" sx={{ flex: 1 }}>
            <ErrorNote error={alerts.error} />
            {alerts.data === null && !alerts.loading && (
              <Alert severity="info">
                Les alertes (rupture, fraude, panier abandonné) arrivent par le flux Kafka / Spark.
                Elles s&apos;afficheront ici quand l&apos;API du tableau de bord tournera.
              </Alert>
            )}
            {alerts.data?.map((a) => (
              <Box key={a.id} sx={{ display: "flex", gap: 1.5, mb: 2 }}>
                <Box
                  sx={{
                    width: 8,
                    height: 8,
                    mt: 0.8,
                    borderRadius: "50%",
                    flexShrink: 0,
                    bgcolor: SEVERITY_COLOR[a.severity] || colors.muted,
                  }}
                />
                <Box>
                  <Typography variant="body2">{a.message}</Typography>
                  <Typography variant="caption" color="text.secondary">
                    {minutesAgo(a.createdAt)}
                  </Typography>
                </Box>
              </Box>
            ))}
            {alerts.data?.length === 0 && (
              <Typography color="text.secondary">Pas d&apos;alerte, c&apos;est calme.</Typography>
            )}
          </Panel>

          <Panel title="État des services">
            {health.data?.map((svc) => (
              <Box
                key={svc.key}
                sx={{
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                  py: 0.5,
                }}
              >
                <Typography variant="body2">{svc.label}</Typography>
                <Box sx={{ display: "flex", gap: 1, alignItems: "center" }}>
                  <Typography variant="caption" sx={mono}>
                    {svc.latencyMs !== null ? `${svc.latencyMs} ms` : ""}
                  </Typography>
                  <StatusChip {...HEALTH_LABEL[svc.state]} />
                </Box>
              </Box>
            ))}
          </Panel>
        </Box>
      </Box>
    </>
  );
}
