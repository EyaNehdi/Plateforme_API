// Same matrix as the brief ("Qui a le droit de faire quoi ?"), checked again by every service
export const ROLE_LABELS = {
  admin: "Admin",
  catalog_manager: "Catalogue",
  analyst: "Analyste",
  logistics: "Logistique",
};

export const can = {
  seeDashboard: ["admin", "catalog_manager", "analyst", "logistics"],
  readOrders: ["admin", "analyst", "logistics"],
  createOrder: ["admin"],
  updateOrderStatus: ["admin"],
  readCatalog: ["admin", "catalog_manager", "analyst", "logistics"],
  editCatalog: ["admin", "catalog_manager"],
  readWarehouses: ["admin", "analyst", "logistics"],
  editStock: ["admin", "logistics"],
};

export const hasRole = (user, allowed) => !!user && user.roles.some((r) => allowed.includes(r));
