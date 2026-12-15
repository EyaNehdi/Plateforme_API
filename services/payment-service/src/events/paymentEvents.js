const { envelope } = require('./envelope');

const TOPIC = 'payments.events';

// row = payments.payments row. Ids as text (contract: "42"), amount in integer cents.
// payment-service does not know the customer or the card: those fields stay null.
function paymentEvent(row) {
  const accepted = row.status === 'accepted';
  return envelope(accepted ? 'payment_authorized' : 'payment_refused', row.order_id, {
    payment_id: String(row.id),
    order_id: String(row.order_id),
    customer_id: null,
    amount_cents: row.amount_cents,
    status: accepted ? 'AUTHORIZED' : 'REFUSED',
    refusal_reason: accepted ? null : row.reason,
    card_fingerprint: null,
  });
}

module.exports = { paymentEvent, TOPIC };
