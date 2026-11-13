import { Navigate, useLocation } from "react-router-dom";
import PropTypes from "prop-types";
import { useAuth } from "context/authContext";

// <ProtectedRoute>                     -> any logged-in user
// <ProtectedRoute roles={["ADMIN"]}>   -> only users with one of these roles
function ProtectedRoute({ roles, children }) {
  const { user, loading } = useAuth();
  const location = useLocation();

  if (loading) return null; // still checking the token

  if (!user) {
    return <Navigate to="/pages/authentication/sign-in" state={{ from: location }} replace />;
  }

  if (roles && !roles.some((role) => user.roles.includes(role))) {
    return <Navigate to="/account" replace />; // logged in but not allowed
  }

  return children;
}

ProtectedRoute.defaultProps = { roles: null };
ProtectedRoute.propTypes = {
  roles: PropTypes.arrayOf(PropTypes.string),
  children: PropTypes.node.isRequired,
};

export default ProtectedRoute;
