import PropTypes from "prop-types";
import { Navigate, Route, Routes, useLocation } from "react-router-dom";
import { CssBaseline, ThemeProvider } from "@mui/material";
import theme from "theme";
import { useAuth } from "context/authContext";
import Layout from "components/Layout";
import Login from "pages/Login";
import { TABS } from "tabs";
import { hasRole } from "utils/roles";

function RequireLogin({ children }) {
  const { user, loading } = useAuth();
  const location = useLocation();
  if (loading) return null;
  if (!user) return <Navigate to="/login" state={{ from: location }} replace />;
  return children;
}

RequireLogin.propTypes = { children: PropTypes.node.isRequired };

export default function App() {
  const { user } = useAuth();
  const tabs = TABS.filter((tab) => hasRole(user, tab.roles));
  const home = tabs[0]?.path || "/login";

  return (
    <ThemeProvider theme={theme}>
      <CssBaseline />
      <Routes>
        <Route path="/login" element={<Login />} />
        <Route
          element={
            <RequireLogin>
              <Layout />
            </RequireLogin>
          }
        >
          {tabs.map((tab) => (
            <Route key={tab.path} path={tab.path} element={tab.element} />
          ))}
          <Route path="*" element={<Navigate to={home} replace />} />
        </Route>
      </Routes>
    </ThemeProvider>
  );
}
