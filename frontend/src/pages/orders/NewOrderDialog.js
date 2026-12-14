import { useEffect, useMemo, useState } from "react";
import PropTypes from "prop-types";
import {
  Alert,
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  IconButton,
  MenuItem,
  TextField,
  Typography,
} from "@mui/material";
import DeleteOutline from "@mui/icons-material/DeleteOutline";
import { api, euros } from "services/api";
import { listProducts } from "services/catalog";
import ErrorNote from "components/ErrorNote";

// The price is shown for information only: orders-service asks the catalog itself
export default function NewOrderDialog({ onClose, onCreated }) {
  const [customers, setCustomers] = useState([]);
  const [products, setProducts] = useState([]);
  const [customerId, setCustomerId] = useState("");
  const [lines, setLines] = useState([{ productId: "", quantity: 1 }]);
  const [error, setError] = useState(null);
  const [result, setResult] = useState(null);
  const [busy, setBusy] = useState(false);
  // same key for every retry of this form: the order is never created twice
  const [idempotencyKey] = useState(() => crypto.randomUUID());

  useEffect(() => {
    Promise.all([api("/customers"), listProducts({ status: "active" })])
      .then(([c, p]) => {
        setCustomers(c);
        setProducts(p);
      })
      .catch(setError);
  }, []);

  const byId = useMemo(() => Object.fromEntries(products.map((p) => [p.productId, p])), [products]);
  const total = lines.reduce(
    (sum, l) => sum + (byId[l.productId]?.priceCents || 0) * (Number(l.quantity) || 0),
    0
  );

  const setLine = (index, patch) =>
    setLines(lines.map((l, i) => (i === index ? { ...l, ...patch } : l)));

  const submit = async () => {
    setBusy(true);
    setError(null);
    try {
      const order = await api("/orders", {
        method: "POST",
        headers: { "Idempotency-Key": idempotencyKey },
        body: {
          customerId: Number(customerId),
          items: lines
            .filter((l) => l.productId)
            .map((l) => ({ productId: Number(l.productId), quantity: Number(l.quantity) })),
        },
      });
      setResult(order);
    } catch (err) {
      setError(err);
    } finally {
      setBusy(false);
    }
  };

  const valid = customerId && lines.some((l) => l.productId && Number(l.quantity) > 0);

  if (result) {
    const paid = result.status === "paid";
    return (
      <Dialog open onClose={() => onCreated(result)} maxWidth="sm" fullWidth>
        <DialogTitle>Commande #{result.id}</DialogTitle>
        <DialogContent>
          <Alert severity={paid ? "success" : "warning"}>
            {paid && `C'est payé : ${euros(result.totalCents)}. Le stock est bien retiré.`}
            {result.status === "payment_failed" &&
              `Paiement refusé (${euros(
                result.totalCents
              )}, la limite est à 200 €). Le stock a été remis en vente.`}
            {result.status === "pending" &&
              "Le paiement ne répond pas. La commande reste en attente et sera terminée par le job de reprise."}
          </Alert>
        </DialogContent>
        <DialogActions>
          <Button variant="contained" onClick={() => onCreated(result)}>
            Voir la commande
          </Button>
        </DialogActions>
      </Dialog>
    );
  }

  return (
    <Dialog open onClose={onClose} maxWidth="sm" fullWidth>
      <DialogTitle>Nouvelle commande</DialogTitle>
      <DialogContent>
        <ErrorNote error={error} />
        {error?.available !== undefined && (
          <Typography variant="body2" sx={{ mb: 2 }}>
            Disponible pour {byId[error.productId]?.name || `le produit ${error.productId}`} :{" "}
            {error.available}
          </Typography>
        )}
        <TextField
          select
          label="Client"
          fullWidth
          value={customerId}
          onChange={(e) => setCustomerId(e.target.value)}
          sx={{ mt: 1, mb: 2 }}
        >
          {customers.map((c) => (
            <MenuItem key={c.id} value={c.id}>
              {c.name} ({c.email})
            </MenuItem>
          ))}
        </TextField>

        {lines.map((line, index) => (
          // eslint-disable-next-line react/no-array-index-key
          <Box key={index} sx={{ display: "flex", gap: 1, mb: 1.5, alignItems: "center" }}>
            <TextField
              select
              label="Produit"
              value={line.productId}
              onChange={(e) => setLine(index, { productId: e.target.value })}
              sx={{ flex: 1 }}
            >
              {products.map((p) => (
                <MenuItem key={p.productId} value={p.productId}>
                  {p.name} - {euros(p.priceCents)}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              label="Qté"
              type="number"
              value={line.quantity}
              inputProps={{ min: 1, max: 100 }}
              onChange={(e) => setLine(index, { quantity: e.target.value })}
              sx={{ width: 90 }}
            />
            <IconButton
              aria-label="Retirer la ligne"
              disabled={lines.length === 1}
              onClick={() => setLines(lines.filter((_, i) => i !== index))}
            >
              <DeleteOutline />
            </IconButton>
          </Box>
        ))}
        <Button size="small" onClick={() => setLines([...lines, { productId: "", quantity: 1 }])}>
          + Ajouter un produit
        </Button>

        <Typography sx={{ mt: 2 }}>
          Total : <strong>{euros(total)}</strong>
          {total > 20000 && (
            <Typography component="span" color="warning.main" variant="body2">
              {" "}
              (au-delà de 200 €, le paiement de test est refusé)
            </Typography>
          )}
        </Typography>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Annuler</Button>
        <Button variant="contained" onClick={submit} disabled={!valid || busy}>
          {busy ? "Envoi..." : "Commander"}
        </Button>
      </DialogActions>
    </Dialog>
  );
}

NewOrderDialog.propTypes = {
  onClose: PropTypes.func.isRequired,
  onCreated: PropTypes.func.isRequired,
};
