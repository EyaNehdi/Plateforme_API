import PropTypes from "prop-types";
import { Alert } from "@mui/material";

// French wording for the codes the services send back. The HTTP status stays visible:
// handy to point at a 401, 403 or 503 during the demo.
const FRIENDLY = {
  unauthorized: "Ta session a expiré, reconnecte-toi.",
  UNAUTHENTICATED: "Ta session a expiré, reconnecte-toi.",
  forbidden: "Ton rôle ne permet pas de faire ça.",
  FORBIDDEN: "Ton rôle ne permet pas de faire ça.",
  insufficient_stock: "Pas assez de stock pour cette commande.",
  product_inactive: "Ce produit est archivé, on ne peut plus le commander.",
  unknown_product: "Ce produit n'existe pas (ou plus).",
  unknown_warehouse: "Cet entrepôt n'existe pas.",
  invalid_transition: "Cette commande ne peut pas passer à cette étape.",
  CONFLICT: "Ce produit a déjà été commandé : archive-le plutôt que de le supprimer.",
  service_unavailable: "Un service est coupé, réessaie dans quelques secondes.",
  SERVICE_UNAVAILABLE: "Un service ne répond pas, réessaie dans quelques secondes.",
  network: "Impossible de joindre la gateway. docker compose est bien lancé ?",
  timeout: "Pas de réponse, le service est peut-être coupé.",
};

export default function ErrorNote({ error, override, sx }) {
  if (!error) return null;
  const status = error.status ? `${error.status} · ` : "";
  const text = override?.[error.status] || FRIENDLY[error.code] || error.message;
  const dependency = error.dependency ? ` (${error.dependency})` : "";
  return (
    <Alert
      severity={error.status === 403 ? "warning" : "error"}
      variant="outlined"
      sx={{ mb: 2, ...sx }}
    >
      {status}
      {text}
      {dependency}
    </Alert>
  );
}

ErrorNote.defaultProps = { error: null, override: null, sx: {} };
ErrorNote.propTypes = { error: PropTypes.object, override: PropTypes.object, sx: PropTypes.object };
