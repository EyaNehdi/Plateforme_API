import { useEffect, useState } from "react";
import PropTypes from "prop-types";
import {
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  Typography,
} from "@mui/material";
import { api, euros } from "services/api";
import { nameMap, productsByIds } from "services/catalog";
import StatusChip, { ORDER_STATUS } from "components/StatusChip";
import ErrorNote from "components/ErrorNote";
import { dateTime } from "utils/format";
import { mono } from "theme";

// paid -> preparing -> delivered, the only moves orders-service accepts by hand
const NEXT = {
  paid: { status: "preparing", label: "Passer en préparation" },
  preparing: { status: "delivered", label: "Marquer comme livrée" },
};

const EXPLAIN = {
  pending: "On attend encore la réponse du paiement. Le job de reprise terminera la commande.",
  payment_failed: "Le paiement a été refusé, donc le stock réservé a été remis en vente.",
  cancelled: "Commande abandonnée par le job de reprise. Le stock est revenu et rien n'a été payé.",
};

export default function OrderDialog({ orderId, canEdit, onClose, onChanged }) {
  const [order, setOrder] = useState(null);
  const [names, setNames] = useState({});
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    api(`/orders/${orderId}`)
      .then(async (o) => {
        setOrder(o);
        setNames(nameMap(await productsByIds(o.items.map((i) => i.productId))));
      })
      .catch(setError);
  }, [orderId]);

  const move = async () => {
    setBusy(true);
    setError(null);
    try {
      setOrder(
        await api(`/orders/${orderId}/status`, {
          method: "PATCH",
          body: { status: NEXT[order.status].status },
        })
      );
      onChanged();
    } catch (err) {
      setError(err);
    } finally {
      setBusy(false);
    }
  };

  const next = order && NEXT[order.status];

  return (
    <Dialog open onClose={onClose} maxWidth="sm" fullWidth>
      <DialogTitle>Commande #{orderId}</DialogTitle>
      <DialogContent>
        <ErrorNote error={error} />
        {order && (
          <>
            <Box sx={{ display: "flex", gap: 2, alignItems: "center", mb: 2 }}>
              <StatusChip {...ORDER_STATUS[order.status]} />
              <Typography variant="body2">{order.customerName}</Typography>
              <Typography variant="body2" color="text.secondary" sx={mono}>
                {dateTime(order.createdAt)}
              </Typography>
            </Box>
            {EXPLAIN[order.status] && (
              <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>
                {EXPLAIN[order.status]}
              </Typography>
            )}
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Produit</TableCell>
                  <TableCell align="right">Qté</TableCell>
                  <TableCell align="right">Prix unitaire</TableCell>
                  <TableCell align="right">Total</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {order.items.map((i) => (
                  <TableRow key={i.productId}>
                    <TableCell>{names[i.productId] || `Produit ${i.productId}`}</TableCell>
                    <TableCell align="right" sx={mono}>
                      {i.quantity}
                    </TableCell>
                    <TableCell align="right" sx={mono}>
                      {euros(i.unitPriceCents)}
                    </TableCell>
                    <TableCell align="right" sx={mono}>
                      {euros(i.unitPriceCents * i.quantity)}
                    </TableCell>
                  </TableRow>
                ))}
                <TableRow>
                  <TableCell colSpan={3} sx={{ fontWeight: 600 }}>
                    Total
                  </TableCell>
                  <TableCell align="right" sx={{ ...mono, fontWeight: 600 }}>
                    {euros(order.totalCents)}
                  </TableCell>
                </TableRow>
              </TableBody>
            </Table>
          </>
        )}
      </DialogContent>
      <DialogActions>
        {canEdit && next && (
          <Button variant="contained" onClick={move} disabled={busy}>
            {next.label}
          </Button>
        )}
        <Button onClick={onClose}>Fermer</Button>
      </DialogActions>
    </Dialog>
  );
}

OrderDialog.propTypes = {
  orderId: PropTypes.number.isRequired,
  canEdit: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  onChanged: PropTypes.func.isRequired,
};
