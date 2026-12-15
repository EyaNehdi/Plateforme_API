import Overview from "pages/Overview";
import Orders from "pages/Orders";
import Catalog from "pages/Catalog";
import Logistics from "pages/Logistics";
import Observability from "pages/Observability";
import { can } from "utils/roles";

// The 5 tabs of the brief. A tab is only shown to the roles that can read its data.
export const TABS = [
  { path: "/", label: "Vue d'ensemble", element: <Overview />, roles: can.seeDashboard },
  { path: "/commandes", label: "Commandes", element: <Orders />, roles: can.readOrders },
  { path: "/catalogue", label: "Catalogue", element: <Catalog />, roles: can.readCatalog },
  { path: "/logistique", label: "Logistique", element: <Logistics />, roles: can.readWarehouses },
  {
    path: "/observabilite",
    label: "Observabilité",
    element: <Observability />,
    roles: can.seeDashboard,
  },
];
