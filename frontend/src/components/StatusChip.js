import PropTypes from "prop-types";
import { Chip } from "@mui/material";
import { colors } from "theme";

const STYLES = {
  green: { bgcolor: "rgba(61,220,151,0.14)", color: colors.mint },
  blue: { bgcolor: "rgba(138,164,255,0.15)", color: colors.blue },
  red: { bgcolor: "rgba(255,92,92,0.15)", color: "#ff8080" },
  orange: { bgcolor: "rgba(255,184,77,0.15)", color: colors.amber },
  grey: { bgcolor: "rgba(255,255,255,0.07)", color: colors.muted },
};

export const ORDER_STATUS = {
  pending: { label: "En attente", tone: "orange" },
  paid: { label: "Payée", tone: "green" },
  preparing: { label: "En préparation", tone: "blue" },
  payment_failed: { label: "Paiement refusé", tone: "red" },
  delivered: { label: "Livrée", tone: "grey" },
  cancelled: { label: "Annulée", tone: "grey" },
};

export default function StatusChip({ label, tone }) {
  return <Chip size="small" label={label} sx={{ ...STYLES[tone], fontWeight: 700, height: 22 }} />;
}

StatusChip.propTypes = {
  label: PropTypes.string.isRequired,
  tone: PropTypes.oneOf(Object.keys(STYLES)).isRequired,
};
