import { useCallback, useMemo, useState } from "react";
import {
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogContentText,
  DialogTitle,
  InputAdornment,
  Link,
  MenuItem,
  Paper,
  TextField,
  Typography,
} from "@mui/material";
import Search from "@mui/icons-material/Search";
import { api, euros } from "services/api";
import { archiveProduct, deleteProduct, listProducts } from "services/catalog";
import { useAuth } from "context/authContext";
import usePolling from "hooks/usePolling";
import useDebounced from "hooks/useDebounced";
import PageHeader from "components/PageHeader";
import LiveBadge from "components/LiveBadge";
import StatusChip from "components/StatusChip";
import ErrorNote from "components/ErrorNote";
import ProductDialog from "pages/catalog/ProductDialog";
import { can, hasRole } from "utils/roles";
import { stockLevel } from "utils/stock";
import { attributeValue } from "utils/format";
import { colors, display, mono } from "theme";

// the dashed line with two notches that makes a card look like a ticket
const notch = {
  content: '""',
  position: "absolute",
  top: -9,
  width: 18,
  height: 18,
  borderRadius: "50%",
  bgcolor: colors.night,
  border: `1px solid ${colors.line}`,
};
const ticketCut = {
  position: "relative",
  mx: -2,
  px: 2,
  borderTop: `2px dashed ${colors.line}`,
  "&::before": { ...notch, left: -10 },
  "&::after": { ...notch, right: -10 },
};

const isTicket = (p) => p.category === "Billetterie";

export default function Catalog() {
  const { user } = useAuth();
  const canEdit = hasRole(user, can.editCatalog);
  const [search, setSearch] = useState("");
  const [category, setCategory] = useState("");
  const [status, setStatus] = useState("active");
  const [editing, setEditing] = useState(null); // {} for a new product
  const [removing, setRemoving] = useState(null);
  const [actionError, setActionError] = useState(null);
  const query = useDebounced(search.trim());

  const load = useCallback(async () => {
    const filter = {
      ...(query && { search: query }),
      ...(category && { category }),
      ...(status && { status }),
    };
    const [products, stock] = await Promise.all([listProducts(filter), api("/stock")]);
    return { products, stock: Object.fromEntries(stock.map((s) => [s.productId, s])) };
  }, [query, category, status]);
  const catalog = usePolling(load, 10000);

  // categories of every product, not only the filtered ones
  const all = usePolling(
    useCallback(() => listProducts({}), []),
    30000
  );
  const categories = useMemo(
    () => [...new Set((all.data || []).map((p) => p.category))].sort(),
    [all.data]
  );

  const run = async (action) => {
    setActionError(null);
    try {
      await action();
      catalog.refresh();
      all.refresh();
    } catch (err) {
      setActionError(err);
    }
  };

  return (
    <>
      <PageHeader
        title="Billets & merch"
        subtitle={
          <>
            Billets et merch, stockés dans MongoDB. Tu peux aussi tout lire en GraphQL{" "}
            <Link href="http://localhost:3004/v1/graphql" target="_blank" rel="noreferrer">
              ici
            </Link>
            .
          </>
        }
        right={
          <>
            {canEdit && (
              <Button variant="contained" onClick={() => setEditing({})}>
                Nouveau produit
              </Button>
            )}
            <LiveBadge updatedAt={catalog.updatedAt} error={catalog.error} />
          </>
        }
      />
      <ErrorNote error={catalog.error || actionError} />

      <Box sx={{ display: "flex", gap: 2, mb: 2, flexWrap: "wrap" }}>
        <TextField
          size="small"
          placeholder="Chercher un concert, un t-shirt..."
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          sx={{ flex: 1, minWidth: 260 }}
          InputProps={{
            startAdornment: (
              <InputAdornment position="start">
                <Search fontSize="small" />
              </InputAdornment>
            ),
          }}
        />
        <TextField
          select
          size="small"
          label="Catégorie"
          value={category}
          onChange={(e) => setCategory(e.target.value)}
          sx={{ minWidth: 180 }}
        >
          <MenuItem value="">Toutes</MenuItem>
          {categories.map((c) => (
            <MenuItem key={c} value={c}>
              {c}
            </MenuItem>
          ))}
        </TextField>
        <TextField
          select
          size="small"
          label="Statut"
          value={status}
          onChange={(e) => setStatus(e.target.value)}
          sx={{ minWidth: 150 }}
        >
          <MenuItem value="active">En vente</MenuItem>
          <MenuItem value="inactive">Archivés</MenuItem>
          <MenuItem value="">Tous</MenuItem>
        </TextField>
      </Box>

      <Box
        sx={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fill, minmax(260px, 1fr))",
          gap: 2,
        }}
      >
        {catalog.data?.products.map((p) => {
          const stock = catalog.data.stock[p.productId];
          return (
            <Paper
              key={p.productId}
              sx={{
                p: 2,
                display: "flex",
                flexDirection: "column",
                borderTop: `3px solid ${isTicket(p) ? colors.pink : colors.amber}`,
              }}
            >
              <Box sx={{ display: "flex", justifyContent: "space-between", gap: 1 }}>
                <Typography sx={{ ...display, fontSize: 24, lineHeight: 1.05 }}>
                  {p.name}
                </Typography>
                {p.status === "inactive" && <StatusChip label="Archivé" tone="grey" />}
              </Box>
              <Typography variant="body2" color="text.secondary">
                {p.category} · #{p.productId}
              </Typography>
              {p.attributes && (
                <Typography variant="caption" color="text.secondary" sx={{ mt: 0.5 }}>
                  {Object.entries(p.attributes)
                    .map(([k, v]) => `${k} : ${attributeValue(v)}`)
                    .join(" · ")}
                </Typography>
              )}
              <Box
                sx={{
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                  mt: "auto",
                  pt: 1.5,
                  ...ticketCut,
                }}
              >
                <Typography sx={{ ...mono, fontWeight: 700, fontSize: 18 }}>
                  {euros(p.priceCents)}
                </Typography>
                {stock ? (
                  <Box sx={{ display: "flex", gap: 1, alignItems: "center" }}>
                    <Typography variant="caption" sx={mono}>
                      Stock {stock.quantity}
                    </Typography>
                    {stock.quantity <= 50 && <StatusChip {...stockLevel(stock.quantity)} />}
                  </Box>
                ) : (
                  <Typography variant="caption" color="text.secondary">
                    pas de stock
                  </Typography>
                )}
              </Box>
              {canEdit && (
                <Box sx={{ display: "flex", gap: 1, mt: 1 }}>
                  <Button size="small" onClick={() => setEditing(p)}>
                    Modifier
                  </Button>
                  {p.status === "active" && (
                    <Button size="small" onClick={() => run(() => archiveProduct(p.productId))}>
                      Archiver
                    </Button>
                  )}
                  <Button size="small" color="error" onClick={() => setRemoving(p)}>
                    Supprimer
                  </Button>
                </Box>
              )}
            </Paper>
          );
        })}
      </Box>
      {catalog.data?.products.length === 0 && (
        <Typography color="text.secondary">Rien trouvé.</Typography>
      )}

      {editing && (
        <ProductDialog
          product={editing.productId ? editing : null}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            catalog.refresh();
            all.refresh();
          }}
        />
      )}

      <Dialog open={!!removing} onClose={() => setRemoving(null)}>
        <DialogTitle>Supprimer « {removing?.name} » ?</DialogTitle>
        <DialogContent>
          <DialogContentText>
            Le produit et son stock vont disparaître. S&apos;il a déjà été commandé, ce sera refusé
            et il faudra plutôt l&apos;archiver.
          </DialogContentText>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setRemoving(null)}>Annuler</Button>
          <Button
            color="error"
            variant="contained"
            onClick={() => {
              const id = removing.productId;
              setRemoving(null);
              run(() => deleteProduct(id));
            }}
          >
            Supprimer
          </Button>
        </DialogActions>
      </Dialog>
    </>
  );
}
