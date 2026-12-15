import PropTypes from "prop-types";
import { Box, Typography } from "@mui/material";

export default function PageHeader({ title, subtitle, right }) {
  return (
    <Box
      sx={{
        display: "flex",
        alignItems: "flex-end",
        justifyContent: "space-between",
        mb: 3,
        gap: 2,
        flexWrap: "wrap",
      }}
    >
      <Box>
        <Typography variant="h5">{title}</Typography>
        {subtitle && (
          <Typography variant="body2" color="text.secondary" sx={{ mt: 0.75 }}>
            {subtitle}
          </Typography>
        )}
      </Box>
      <Box sx={{ display: "flex", gap: 1.5, alignItems: "center" }}>{right}</Box>
    </Box>
  );
}

PageHeader.defaultProps = { subtitle: null, right: null };
PageHeader.propTypes = {
  title: PropTypes.string.isRequired,
  subtitle: PropTypes.node,
  right: PropTypes.node,
};
