import PropTypes from "prop-types";
import { Box, Paper, Typography } from "@mui/material";
import { colors, display } from "theme";

// looks like a ticket stub: coloured edge, big number
export default function KpiCard({ label, value, note, noteColor, accent }) {
  return (
    <Paper sx={{ p: 2.25, flex: 1, minWidth: 200, position: "relative", overflow: "hidden" }}>
      <Box sx={{ position: "absolute", left: 0, top: 0, bottom: 0, width: 4, bgcolor: accent }} />
      <Typography
        variant="caption"
        sx={{ color: "text.secondary", textTransform: "uppercase", letterSpacing: "0.08em" }}
      >
        {label}
      </Typography>
      <Typography sx={{ ...display, fontSize: 44, lineHeight: 1.1, my: 0.5 }}>{value}</Typography>
      <Typography variant="caption" sx={{ color: noteColor }}>
        {note}
      </Typography>
    </Paper>
  );
}

KpiCard.defaultProps = { note: "", noteColor: "text.secondary", accent: colors.pink };
KpiCard.propTypes = {
  label: PropTypes.string.isRequired,
  value: PropTypes.node.isRequired,
  note: PropTypes.node,
  noteColor: PropTypes.string,
  accent: PropTypes.string,
};
