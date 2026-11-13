import { createContext, useContext, useEffect, useState } from "react";
import PropTypes from "prop-types";
import { api } from "services/api";

const AuthContext = createContext(null);

export const useAuth = () => useContext(AuthContext);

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
      .catch(() => localStorage.removeItem("token"))
      .finally(() => setLoading(false));
  }, []);

  const saveSession = (res) => {
    localStorage.setItem("token", res.token);
    setUser({ email: res.email, roles: res.roles });
    return res;
  };

  const login = async (email, password) =>
    saveSession(await api("/auth/login", { method: "POST", body: { email, password } }));

  const register = async (email, password) =>
    saveSession(await api("/auth/register", { method: "POST", body: { email, password } }));

  const logout = () => {
    localStorage.removeItem("token");
    setUser(null);
  };

  const isAdmin = !!user && user.roles.includes("ADMIN");

  return (
    <AuthContext.Provider value={{ user, loading, isAdmin, login, register, logout }}>
      {children}
    </AuthContext.Provider>
  );
}

AuthProvider.propTypes = { children: PropTypes.node.isRequired };
