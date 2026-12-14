import { useEffect, useState } from "react";
import PropTypes from "prop-types";
import {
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
import { api } from "services/api";
import { createProduct, updateProduct } from "services/catalog";
import ErrorNote from "components/ErrorNote";

// attributes are free per category: "42" becomes a number, "[\"S\",\"M\"]" a list, the rest text
const parseValue = (text) => {
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
};
const showValue = (value) => (typeof value === "string" ? value : JSON.stringify(value));

export default function ProductDialog({ product, onClose, onSaved }) {
  const isNew = !product;
  const [form, setForm] = useState({
    name: product?.name || "",
    category: product?.category || "",
    price: product ? (product.priceCents / 100).toFixed(2) : "",
    description: product?.description || "",
    tags: product?.tags.join(", ") || "",
    initialQuantity: "0",
    warehouseId: "",
  });
  const [attributes, setAttributes] = useState(
    Object.entries(product?.attributes || {}).map(([key, value]) => ({
      key,
      value: showValue(value),
    }))
  );
  const [warehouses, setWarehouses] = useState(null); // null: this role cannot list them
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (isNew)
      api("/warehouses")
        .then(setWarehouses)
        .catch(() => setWarehouses(null));
  }, [isNew]);

  const set = (field) => (e) => setForm({ ...form, [field]: e.target.value });

  const submit = async (e) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    const input = {
      name: form.name.trim(),
      category: form.category.trim(),
      priceCents: Math.round(Number(form.price.replace(",", ".")) * 100),
      description: form.description.trim() || null,
      tags: form.tags
        .split(",")
        .map((t) => t.trim())
        .filter(Boolean),
      attributes: Object.fromEntries(
        attributes.filter((a) => a.key.trim()).map((a) => [a.key.trim(), parseValue(a.value)])
      ),
    };
    try {
      if (isNew) {
        await createProduct({
          ...input,
          initialQuantity: Number(form.initialQuantity) || 0,
          warehouseId: form.warehouseId ? Number(form.warehouseId) : null,
        });
      } else {
        await updateProduct(product.productId, input);
      }
      onSaved();
    } catch (err) {
      setError(err);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Dialog open onClose={onClose} maxWidth="sm" fullWidth>
      <form onSubmit={submit}>
        <DialogTitle>{isNew ? "Nouveau produit" : `Modifier #${product.productId}`}</DialogTitle>
        <DialogContent>
          <ErrorNote error={error} />
          <Box sx={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 2, mt: 1 }}>
            <TextField
              label="Nom"
              required
              value={form.name}
              onChange={set("name")}
              sx={{ gridColumn: "1 / -1" }}
            />
            <TextField
              label="Catégorie"
              required
              value={form.category}
              onChange={set("category")}
              helperText="Billetterie, Textile, Musique..."
            />
            <TextField
              label="Prix (€)"
              required
              value={form.price}
              onChange={set("price")}
              inputProps={{ inputMode: "decimal", pattern: "[0-9]+([.,][0-9]{1,2})?" }}
            />
            <TextField
              label="Description"
              multiline
              minRows={2}
              value={form.description}
              onChange={set("description")}
              sx={{ gridColumn: "1 / -1" }}
            />
            <TextField
              label="Tags (séparés par des virgules)"
              value={form.tags}
              onChange={set("tags")}
              sx={{ gridColumn: "1 / -1" }}
            />
            {isNew && (
              <>
                <TextField
                  label="Stock initial"
                  type="number"
                  inputProps={{ min: 0 }}
                  value={form.initialQuantity}
                  onChange={set("initialQuantity")}
                />
                {warehouses ? (
                  <TextField
                    select
                    label="Entrepôt"
                    value={form.warehouseId}
                    onChange={set("warehouseId")}
                  >
                    <MenuItem value="">Aucun (places de concert)</MenuItem>
                    {warehouses.map((w) => (
                      <MenuItem key={w.id} value={w.id}>
                        {w.name}
                      </MenuItem>
                    ))}
                  </TextField>
                ) : (
                  <TextField
                    label="Entrepôt (id, vide = places)"
                    type="number"
                    value={form.warehouseId}
                    onChange={set("warehouseId")}
                  />
                )}
              </>
            )}
          </Box>

          <Typography variant="subtitle2" sx={{ mt: 3, mb: 1 }}>
            Caractéristiques (différentes selon le produit)
          </Typography>
          {attributes.map((a, index) => (
            // eslint-disable-next-line react/no-array-index-key
            <Box key={index} sx={{ display: "flex", gap: 1, mb: 1 }}>
              <TextField
                size="small"
                placeholder="nom (ex. salle)"
                value={a.key}
                onChange={(e) =>
                  setAttributes(
                    attributes.map((x, i) => (i === index ? { ...x, key: e.target.value } : x))
                  )
                }
              />
              <TextField
                size="small"
                placeholder='valeur (ex. Zénith ou ["S","M"])'
                value={a.value}
                sx={{ flex: 1 }}
                onChange={(e) =>
                  setAttributes(
                    attributes.map((x, i) => (i === index ? { ...x, value: e.target.value } : x))
                  )
                }
              />
              <IconButton
                aria-label="Retirer"
                onClick={() => setAttributes(attributes.filter((_, i) => i !== index))}
              >
                <DeleteOutline />
              </IconButton>
            </Box>
          ))}
          <Button
            size="small"
            onClick={() => setAttributes([...attributes, { key: "", value: "" }])}
          >
            + Ajouter une caractéristique
          </Button>
        </DialogContent>
        <DialogActions>
          <Button onClick={onClose}>Annuler</Button>
          <Button type="submit" variant="contained" disabled={busy}>
            {isNew ? "Créer" : "Enregistrer"}
          </Button>
        </DialogActions>
      </form>
    </Dialog>
  );
}

ProductDialog.defaultProps = { product: null };
ProductDialog.propTypes = {
  product: PropTypes.object,
  onClose: PropTypes.func.isRequired,
  onSaved: PropTypes.func.isRequired,
};
