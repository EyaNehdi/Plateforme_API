const { envelope } = require('./envelope');

const TOPIC = 'orders.events';

// Status written in the event (contract enum), for each event type
const STATUS = {
  order_created: 'PENDING',
  order_paid: 'PAID',
  order_payment_failed: 'PAYMENT_FAILED',
  order_out_of_stock: 'OUT_OF_STOCK',
  order_cancelled: 'CANCELLED',
};

// order = row of orderRepository.findById (with its items and the customer email).
// Ids are the database keys written as text (contract: "42"); amounts are integer cents.
function orderEvent(eventType, order, extra = {}) {
  const lines = order.items.map((i) => ({
    item_type: i.item_type,
    product_id: String(i.product_id),
    category_code: null,
    // a merch product has one stock line only: its sku is its product_id
    sku: i.item_type === 'MERCH' ? String(i.product_id) : null,
    quantity: i.quantity,
    unit_price_cents: i.unit_price_cents,
  }));
  const quantityOf = (type) => lines.filter((l) => l.item_type === type).reduce((sum, l) => sum + l.quantity, 0);

  const payload = {
    order_id: String(order.id),
    customer_id: String(order.customer_id),
    status: STATUS[eventType],
    total_cents: order.total_cents,
    ticket_qty: quantityOf('TICKET'),
    merch_qty: quantityOf('MERCH'),
    channel: 'web',
    lines,
    ...extra,
  };
  // personal data: the email is only in order_created (pseudonymised later in the lakehouse)
  if (eventType === 'order_created') payload.customer_email = order.customer_email;
  return envelope(eventType, order.id, payload); // key = order_id: all events of an order in one partition
}

module.exports = { orderEvent, TOPIC, STATUS };
