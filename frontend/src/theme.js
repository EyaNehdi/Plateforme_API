import { createTheme } from "@mui/material/styles";

// Night-show palette: dark room, pink and amber spotlights
export const colors = {
  night: "#0e0b16",
  stage: "#181324",
  stageHigh: "#211a31",
  line: "#2d2443",
  text: "#f4f0ff",
  muted: "#a49bb8",
  pink: "#ff4d8d",
  amber: "#ffb84d",
  mint: "#3ddc97",
  red: "#ff5c5c",
  blue: "#8aa4ff",
};

export const display = { fontFamily: '"Bebas Neue", Impact, "Arial Narrow", sans-serif' };
export const mono = { fontFamily: '"Space Mono", Consolas, monospace' };

const theme = createTheme({
  palette: {
    mode: "dark",
    primary: { main: colors.pink },
    secondary: { main: colors.amber },
    success: { main: colors.mint },
    warning: { main: colors.amber },
    error: { main: colors.red },
    info: { main: colors.blue },
    background: { default: colors.night, paper: colors.stage },
    text: { primary: colors.text, secondary: colors.muted },
    divider: colors.line,
  },
  shape: { borderRadius: 14 },
  typography: {
    fontFamily: '"Manrope", "Segoe UI", Arial, sans-serif',
    h5: { ...display, fontSize: "2.6rem", letterSpacing: "0.02em", lineHeight: 1 },
    h6: { ...display, fontSize: "1.45rem", letterSpacing: "0.03em", fontWeight: 400 },
    button: { fontWeight: 700 },
  },
  components: {
    MuiCssBaseline: {
      styleOverrides: {
        body: {
          backgroundImage: `radial-gradient(900px 500px at 85% -10%, rgba(255,77,141,0.18), transparent 60%),
            radial-gradient(700px 400px at -10% 10%, rgba(255,184,77,0.10), transparent 60%)`,
          backgroundAttachment: "fixed",
        },
      },
    },
    MuiPaper: {
      defaultProps: { elevation: 0 },
      styleOverrides: { root: { backgroundImage: "none", border: `1px solid ${colors.line}` } },
    },
    MuiButton: {
      defaultProps: { disableElevation: true },
      styleOverrides: {
        root: { textTransform: "none", borderRadius: 999 },
        containedPrimary: {
          background: `linear-gradient(90deg, ${colors.pink}, #ff7a59)`,
          color: "#fff",
        },
      },
    },
    MuiTableCell: {
      styleOverrides: {
        root: { borderColor: colors.line },
        head: {
          color: colors.muted,
          fontWeight: 600,
          fontSize: "0.75rem",
          textTransform: "uppercase",
          letterSpacing: "0.06em",
        },
      },
    },
    MuiDialog: { styleOverrides: { paper: { backgroundColor: colors.stageHigh } } },
    MuiOutlinedInput: { styleOverrides: { root: { backgroundColor: "rgba(255,255,255,0.03)" } } },
  },
});

export default theme;
