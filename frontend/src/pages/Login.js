import { useState } from "react";
import { Navigate, useLocation } from "react-router-dom";
import { Box, Button, Paper, TextField, Typography } from "@mui/material";
import { useAuth } from "context/authContext";
import ErrorNote from "components/ErrorNote";
import { colors, display } from "theme";

export default function Login() {
  const { user, login } = useAuth();
  const location = useLocation();
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);

  if (user) return <Navigate to={location.state?.from?.pathname || "/"} replace />;

  const submit = async (e) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      await login(email, password);
    } catch (err) {
      setError(err);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Box
      sx={{
        minHeight: "100vh",
        display: "grid",
        gridTemplateColumns: { md: "1.2fr 1fr" },
        alignItems: "center",
        px: { xs: 3, md: 10 },
        gap: 6,
        background: `radial-gradient(600px 600px at 20% 30%, rgba(255,77,141,0.25), transparent 70%),
          radial-gradient(500px 500px at 70% 90%, rgba(255,184,77,0.15), transparent 70%)`,
      }}
    >
      <Box sx={{ display: { xs: "none", md: "block" } }}>
        <Typography sx={{ ...display, fontSize: 120, lineHeight: 0.9 }}>MARKET</Typography>
        <Typography sx={{ ...display, fontSize: 48, lineHeight: 1, color: colors.amber }}>
          Tournée 2027
        </Typography>
        <Typography sx={{ mt: 3, color: colors.muted, maxWidth: 420 }}>
          Billets, merch et coulisses de la tournée. Connecte-toi avec ton compte équipe.
        </Typography>
      </Box>

      <Paper component="form" onSubmit={submit} sx={{ p: 4, maxWidth: 400, width: "100%" }}>
        <Typography variant="h6" sx={{ fontSize: 30, mb: 0.5 }}>
          Accès backstage
        </Typography>
        <Typography variant="body2" color="text.secondary" sx={{ mb: 3 }}>
          Réservé à l&apos;équipe Market
        </Typography>
        <ErrorNote error={error} override={{ 401: "Email ou mot de passe incorrect." }} />
        <TextField
          label="Email"
          type="email"
          fullWidth
          required
          autoFocus
          value={email}
          onChange={(e) => setEmail(e.target.value)}
          sx={{ mb: 2 }}
        />
        <TextField
          label="Mot de passe"
          type="password"
          fullWidth
          required
          value={password}
          onChange={(e) => setPassword(e.target.value)}
          sx={{ mb: 3 }}
        />
        <Button type="submit" variant="contained" size="large" fullWidth disabled={busy}>
          {busy ? "Connexion..." : "Entrer"}
        </Button>
      </Paper>
    </Box>
  );
}
