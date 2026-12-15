const toSummary = (row) => ({
  id: row.id,
  customerId: row.customer_id,
  customerName: row.customer_name,
  totalCents: row.total_cents,
  status: row.status,
  createdAt: row.created_at,
});

const toOrder = (row) => ({
  ...toSummary(row),
  items: row.items.map((i) => ({
    productId: i.product_id,
    quantity: i.quantity,
    unitPriceCents: i.unit_price_cents,
  })),
});

module.exports = { toSummary, toOrder };
