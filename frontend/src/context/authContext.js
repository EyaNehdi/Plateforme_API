import { createContext, useContext, useEffect, useState } from "react";
import PropTypes from "prop-types";
import { api } from "services/api";

const AuthContext = createContext(null);

export const useAuth = () => useContext(AuthContext);

const clearTokens = () => {
  localStorage.removeItem("token");
  localStorage.removeItem("refreshToken");
};

export function AuthProvider({ children }) {
  const [user, setUser] = useState(null); // { email, roles }
  const [loading, setLoading] = useState(true);

  // On page load, check the stored token with the backend
  useEffect(() => {
    if (!localStorage.getItem("token")) {
      setLoading(false);
      return;
    }
    api("/auth/me")
      .then(setUser)
      .catch(clearTokens)
      .finally(() => setLoading(false));
  }, []);

  // refresh token expired too: back to the login page
  useEffect(() => {
    const onExpired = () => {
      clearTokens();
      setUser(null);
    };
    window.addEventListener("session-expired", onExpired);
    return () => window.removeEventListener("session-expired", onExpired);
  }, []);

  const login = async (email, password) => {
    const res = await api("/auth/login", { method: "POST", body: { email, password } });
    localStorage.setItem("token", res.accessToken);
    localStorage.setItem("refreshToken", res.refreshToken);
    setUser({ email: res.email, roles: res.roles });
    return res;
  };

  const logout = () => {
    clearTokens();
    setUser(null);
  };

  return (
    <AuthContext.Provider value={{ user, loading, login, logout }}>{children}</AuthContext.Provider>
  );
}

AuthProvider.propTypes = { children: PropTypes.node.isRequired };
