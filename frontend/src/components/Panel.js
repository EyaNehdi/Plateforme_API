import PropTypes from "prop-types";
import { Box, Paper, Typography } from "@mui/material";

export default function Panel({ title, action, children, sx }) {
  return (
    <Paper sx={{ p: 2.5, ...sx }}>
      {(title || action) && (
        <Box sx={{ display: "flex", alignItems: "center", justifyContent: "space-between", mb: 2 }}>
          <Typography variant="h6">{title}</Typography>
          {action}
        </Box>
      )}
      {children}
    </Paper>
  );
}

Panel.defaultProps = { title: null, action: null, sx: {} };
Panel.propTypes = {
  title: PropTypes.node,
  action: PropTypes.node,
  children: PropTypes.node.isRequired,
  sx: PropTypes.object,
};
