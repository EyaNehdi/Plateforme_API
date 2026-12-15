import PropTypes from "prop-types";
import { Box, Tooltip, Typography } from "@mui/material";
import { colors } from "theme";

// Orders per hour, the current hour lit like a spotlight
export default function HourBars({ hours }) {
  const now = new Date().getHours();
  // the usual opening hours, widened if orders came in earlier or later
  const busy = hours.filter((h) => h.orders > 0).map((h) => h.hour);
  const from = Math.min(9, ...busy);
  const to = Math.max(21, now, ...busy);
  const shown = hours.filter((h) => h.hour >= from && h.hour <= to);
  const max = Math.max(1, ...shown.map((h) => h.orders));

  return (
    <Box sx={{ display: "flex", alignItems: "flex-end", gap: 1, height: 160, pt: 1 }}>
      {shown.map((h) => (
        <Box key={h.hour} sx={{ flex: 1, textAlign: "center" }}>
          <Tooltip title={`${h.orders} commande(s) entre ${h.hour}h et ${h.hour + 1}h`}>
            <Box
              sx={{
                height: `${Math.max(4, (h.orders / max) * 120)}px`,
                background:
                  h.hour === now
                    ? `linear-gradient(180deg, ${colors.amber}, ${colors.pink})`
                    : "rgba(255,77,141,0.28)",
                boxShadow: h.hour === now ? `0 0 18px rgba(255,184,77,0.45)` : "none",
                borderRadius: "6px 6px 0 0",
                transition: "height 0.4s",
              }}
            />
          </Tooltip>
          <Typography variant="caption" color="text.secondary">
            {h.hour}h
          </Typography>
        </Box>
      ))}
    </Box>
  );
}

HourBars.propTypes = {
  hours: PropTypes.arrayOf(PropTypes.shape({ hour: PropTypes.number, orders: PropTypes.number }))
    .isRequired,
};
