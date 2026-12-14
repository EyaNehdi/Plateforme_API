// Stock levels used by the overview and the catalog
export const CRITICAL = 20;
export const WATCH = 50;

export function stockLevel(quantity) {
  if (quantity === 0) return { label: "Rupture", tone: "red" };
  if (quantity <= CRITICAL) return { label: "Critique", tone: "red" };
  if (quantity <= WATCH) return { label: "Attention", tone: "orange" };
  return { label: "Normal", tone: "green" };
}
