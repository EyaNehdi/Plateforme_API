import { useCallback, useState } from "react";
import {
  Button,
  MenuItem,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  TextField,
} from "@mui/material";
import { api, euros } from "services/api";
import { useAuth } from "context/authContext";
import usePolling from "hooks/usePolling";
import PageHeader from "components/PageHeader";
import LiveBadge from "components/LiveBadge";
import Panel from "components/Panel";
import StatusChip, { ORDER_STATUS } from "components/StatusChip";
import ErrorNote from "components/ErrorNote";
import OrderDialog from "pages/orders/OrderDialog";
import NewOrderDialog from "pages/orders/NewOrderDialog";
import { can, hasRole } from "utils/roles";
import { dateTime } from "utils/format";
import { mono } from "theme";

export default function Orders() {
  const { user } = useAuth();
  const [status, setStatus] = useState("");
  const [openId, setOpenId] = useState(null);
  const [creating, setCreating] = useState(false);

  const orders = usePolling(
    useCallback(() => api(`/orders?limit=100${status ? `&status=${status}` : ""}`), [status]),
    5000
  );

  return (
    <>
      <PageHeader
        title="Commandes"
        subtitle="Chaque commande passe par le catalogue, le stock puis le paiement"
        right={
          <>
            {hasRole(user, can.createOrder) && (
              <Button variant="contained" onClick={() => setCreating(true)}>
                Nouvelle commande
              </Button>
            )}
            <LiveBadge updatedAt={orders.updatedAt} error={orders.error} />
          </>
        }
      />
      <ErrorNote error={orders.error} />

      <Panel
        title="Dernières commandes"
        action={
          <TextField
            select
            size="small"
            label="Statut"
            value={status}
            onChange={(e) => setStatus(e.target.value)}
            sx={{ minWidth: 180 }}
          >
            <MenuItem value="">Tous</MenuItem>
            {Object.entries(ORDER_STATUS).map(([key, s]) => (
              <MenuItem key={key} value={key}>
                {s.label}
              </MenuItem>
            ))}
          </TextField>
        }
      >
        <Table size="small">
          <TableHead>
            <TableRow>
              <TableCell>N°</TableCell>
              <TableCell>Client</TableCell>
              <TableCell align="right">Montant</TableCell>
              <TableCell>Statut</TableCell>
              <TableCell>Date</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {orders.data?.map((o) => (
              <TableRow key={o.id} hover sx={{ cursor: "pointer" }} onClick={() => setOpenId(o.id)}>
                <TableCell sx={mono}>#{o.id}</TableCell>
                <TableCell>{o.customerName}</TableCell>
                <TableCell align="right" sx={mono}>
                  {euros(o.totalCents)}
                </TableCell>
                <TableCell>
                  <StatusChip {...ORDER_STATUS[o.status]} />
                </TableCell>
                <TableCell sx={mono}>{dateTime(o.createdAt)}</TableCell>
              </TableRow>
            ))}
            {orders.data?.length === 0 && (
              <TableRow>
                <TableCell colSpan={5}>Pas encore de commande.</TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </Panel>

      {openId && (
        <OrderDialog
          orderId={openId}
          canEdit={hasRole(user, can.updateOrderStatus)}
          onClose={() => setOpenId(null)}
          onChanged={orders.refresh}
        />
      )}
      {creating && (
        <NewOrderDialog
          onClose={() => setCreating(false)}
          onCreated={(order) => {
            orders.refresh();
            setCreating(false);
            setOpenId(order.id);
          }}
        />
      )}
    </>
  );
}
