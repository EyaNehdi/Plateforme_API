import PropTypes from "prop-types";
import { Box, Tooltip } from "@mui/material";
import { keyframes } from "@mui/system";
import { colors, mono } from "theme";

const pulse = keyframes`
  0% { box-shadow: 0 0 0 0 rgba(255,77,141,0.7); }
  70% { box-shadow: 0 0 0 8px rgba(255,77,141,0); }
  100% { box-shadow: 0 0 0 0 rgba(255,77,141,0); }
`;

// "ON AIR" style badge: pink and pulsing while the data comes in, red when it stops
export default function LiveBadge({ updatedAt, error }) {
  const ok = !error;
  const time = updatedAt ? updatedAt.toLocaleTimeString("fr-FR") : "-";
  return (
    <Tooltip title={ok ? `Mis à jour à ${time}` : `Problème : ${error.message}`}>
      <Box
        sx={{
          ...mono,
          display: "inline-flex",
          alignItems: "center",
          gap: 1,
          px: 1.5,
          py: 0.5,
          borderRadius: 999,
          border: `1px solid ${ok ? colors.pink : colors.red}`,
          color: ok ? colors.pink : colors.red,
          fontSize: 12,
          fontWeight: 700,
          letterSpacing: "0.12em",
        }}
      >
        <Box
          sx={{
            width: 8,
            height: 8,
            borderRadius: "50%",
            bgcolor: ok ? colors.pink : colors.red,
            animation: ok ? `${pulse} 1.6s infinite` : "none",
          }}
        />
        {ok ? "LIVE" : "COUPÉ"}
      </Box>
    </Tooltip>
  );
}

LiveBadge.defaultProps = { updatedAt: null, error: null };
LiveBadge.propTypes = { updatedAt: PropTypes.instanceOf(Date), error: PropTypes.object };
