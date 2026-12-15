const toPayment = (row) => ({
  id: row.id,
  orderId: row.order_id,
  amountCents: row.amount_cents,
  status: row.status,
  reason: row.reason,
  createdAt: row.created_at,
});

module.exports = { toPayment };
