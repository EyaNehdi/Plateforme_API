import { useCallback, useState } from "react";
import PropTypes from "prop-types";
import {
  Alert,
  Box,
  Button,
  LinearProgress,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  TextField,
  Typography,
} from "@mui/material";
import { api } from "services/api";
import { listProducts, nameMap } from "services/catalog";
import { useAuth } from "context/authContext";
import usePolling from "hooks/usePolling";
import PageHeader from "components/PageHeader";
import LiveBadge from "components/LiveBadge";
import Panel from "components/Panel";
import StatusChip from "components/StatusChip";
import ErrorNote from "components/ErrorNote";
import { can, hasRole } from "utils/roles";
import { mono } from "theme";

function StockRow({ line, name, canEdit, onSaved }) {
  const [value, setValue] = useState(String(line.quantity));
  const [error, setError] = useState(null);
  const changed = Number(value) !== line.quantity;

  const save = async () => {
    setError(null);
    try {
      await api(`/inventory/${line.productId}`, {
        method: "PUT",
        body: { quantity: Number(value) },
      });
      onSaved();
    } catch (err) {
      setError(err);
    }
  };

  return (
    <TableRow>
      <TableCell>{name || `Produit ${line.productId}`}</TableCell>
      <TableCell align="right" sx={mono}>
        {line.reserved}
      </TableCell>
      <TableCell align="right">
        {canEdit ? (
          <Box sx={{ display: "flex", gap: 1, justifyContent: "flex-end", alignItems: "center" }}>
            {error && (
              <Typography variant="caption" color="error">
                {error.status} {error.message}
              </Typography>
            )}
            <TextField
              size="small"
              type="number"
              value={value}
              inputProps={{ min: 0, style: { textAlign: "right", width: 70 } }}
              onChange={(e) => setValue(e.target.value)}
            />
            <Button size="small" disabled={!changed || value === ""} onClick={save}>
              Enregistrer
            </Button>
          </Box>
        ) : (
          <Typography sx={mono}>{line.quantity}</Typography>
        )}
      </TableCell>
    </TableRow>
  );
}

StockRow.defaultProps = { name: null };
StockRow.propTypes = {
  line: PropTypes.shape({
    productId: PropTypes.number,
    quantity: PropTypes.number,
    reserved: PropTypes.number,
  }).isRequired,
  name: PropTypes.string,
  canEdit: PropTypes.bool.isRequired,
  onSaved: PropTypes.func.isRequired,
};

export default function Logistics() {
  const { user } = useAuth();
  const canEdit = hasRole(user, can.editStock);

  const warehouses = usePolling(
    useCallback(() => api("/warehouses"), []),
    5000
  );
  const stock = usePolling(
    useCallback(async () => {
      const [lines, products] = await Promise.all([api("/stock"), listProducts({})]);
      return { lines, names: nameMap(products) };
    }, []),
    15000
  );

  const saturated = (warehouses.data || []).filter((w) => w.status === "near_saturation");

  return (
    <>
      <PageHeader
        title="Entrepôts"
        subtitle="Remplissage de chaque entrepôt (stock / capacité), lu en direct sur le service Stock"
        right={<LiveBadge updatedAt={warehouses.updatedAt} error={warehouses.error} />}
      />
      <ErrorNote error={warehouses.error} />

      {saturated.map((w) => (
        <Alert key={w.id} severity="warning" sx={{ mb: 2 }}>
          {w.name} est plein à {w.fillRate.toFixed(0)} %, on dépasse les 90 %.
        </Alert>
      ))}

      <Panel title="Remplissage" sx={{ mb: 2 }}>
        {warehouses.data?.map((w) => (
          <Box
            key={w.id}
            sx={{
              display: "grid",
              gridTemplateColumns: "200px 1fr 60px 150px",
              gap: 2,
              alignItems: "center",
              py: 1.25,
            }}
          >
            <Typography variant="body2">{w.name}</Typography>
            <LinearProgress
              variant="determinate"
              value={Math.min(100, w.fillRate)}
              color={w.status === "near_saturation" ? "warning" : "success"}
              sx={{ height: 10, borderRadius: 5, bgcolor: "rgba(255,255,255,0.06)" }}
            />
            <Typography variant="body2" sx={mono}>
              {w.fillRate.toFixed(0)} %
            </Typography>
            <Box>
              {w.status === "near_saturation" ? (
                <StatusChip label="Presque plein" tone="orange" />
              ) : (
                <StatusChip label="OK" tone="green" />
              )}
              <Typography variant="caption" color="text.secondary" sx={{ ml: 1, ...mono }}>
                {w.stockUnits}/{w.capacityUnits}
              </Typography>
            </Box>
          </Box>
        ))}
      </Panel>

      <ErrorNote error={stock.error} />
      <Box
        sx={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fill, minmax(420px, 1fr))",
          gap: 2,
        }}
      >
        {warehouses.data?.map((w) => (
          <Panel key={w.id} title={w.name}>
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Produit</TableCell>
                  <TableCell align="right">Réservé</TableCell>
                  <TableCell align="right">Disponible</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {stock.data?.lines
                  .filter((l) => l.warehouseId === w.id)
                  .map((l) => (
                    <StockRow
                      key={`${l.productId}-${l.quantity}`}
                      line={l}
                      name={stock.data.names[l.productId]}
                      canEdit={canEdit}
                      onSaved={() => {
                        stock.refresh();
                        warehouses.refresh();
                      }}
                    />
                  ))}
              </TableBody>
            </Table>
          </Panel>
        ))}
      </Box>
    </>
  );
}
