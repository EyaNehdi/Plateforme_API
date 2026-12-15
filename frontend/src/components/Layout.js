import { NavLink, Outlet } from "react-router-dom";
import { Box, Button, Typography } from "@mui/material";
import { useAuth } from "context/authContext";
import { hasRole, ROLE_LABELS } from "utils/roles";
import { TABS } from "tabs";
import { colors, display } from "theme";

export default function Layout() {
  const { user, logout } = useAuth();
  const tabs = TABS.filter((tab) => hasRole(user, tab.roles));

  return (
    <Box sx={{ minHeight: "100vh" }}>
      <Box
        component="header"
        sx={{
          position: "sticky",
          top: 0,
          zIndex: 10,
          display: "flex",
          alignItems: "center",
          gap: 4,
          px: 4,
          height: 68,
          bgcolor: "rgba(14,11,22,0.85)",
          backdropFilter: "blur(10px)",
          borderBottom: `1px solid ${colors.line}`,
        }}
      >
        <Box sx={{ display: "flex", alignItems: "baseline", gap: 1 }}>
          <Typography sx={{ ...display, fontSize: 32, lineHeight: 1, color: colors.text }}>
            MARKET
          </Typography>
          <Typography
            sx={{ fontSize: 11, color: colors.amber, letterSpacing: "0.2em", fontWeight: 700 }}
          >
            BACKSTAGE
          </Typography>
        </Box>

        <Box component="nav" sx={{ display: "flex", gap: 0.5, flex: 1 }}>
          {tabs.map((tab) => (
            <Box
              key={tab.path}
              component={NavLink}
              to={tab.path}
              end={tab.path === "/"}
              sx={{
                px: 2,
                py: 0.9,
                borderRadius: 999,
                fontSize: 14,
                fontWeight: 600,
                color: colors.muted,
                textDecoration: "none",
                "&:hover": { color: colors.text },
                "&.active": { color: colors.night, bgcolor: colors.amber },
              }}
            >
              {tab.label}
            </Box>
          ))}
        </Box>

        <Box sx={{ textAlign: "right", fontSize: 12, color: colors.muted, lineHeight: 1.4 }}>
          <div style={{ color: colors.text }}>{user.email}</div>
          <div>{user.roles.map((r) => ROLE_LABELS[r] || r).join(", ")}</div>
        </Box>
        <Button size="small" variant="outlined" color="inherit" onClick={logout}>
          Déconnexion
        </Button>
      </Box>

      <Box component="main" sx={{ px: 4, py: 4, maxWidth: 1440, mx: "auto" }}>
        <Outlet />
      </Box>
    </Box>
  );
}
