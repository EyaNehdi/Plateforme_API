const { orderEvent, TOPIC, STATUS } = require('../src/events/orderEvents');
const { toTopicMessages } = require('../src/events/relay');
const { contractErrors } = require('./kafkaContract');

// a row as orderRepository.findById returns it
const order = {
  id: 42,
  customer_id: 3,
  customer_name: 'Sophie Durand',
  customer_email: 'sophie.durand@example.com',
  total_cents: 2 * 6900 + 2500,
  status: 'pending',
  created_at: new Date(),
  items: [
    { product_id: 1, quantity: 2, unit_price_cents: 6900, item_type: 'TICKET' },
    { product_id: 5, quantity: 1, unit_price_cents: 2500, item_type: 'MERCH' },
  ],
};

describe('orders.events follow the Kafka contract', () => {
  test.each(Object.keys(STATUS))('%s', (type) => {
    const extra = type === 'order_created' || type === 'order_paid' ? {} : { failure_reason: 'test' };
    const event = orderEvent(type, order, extra);
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event.key).toBe('42'); // partition key = order_id
    expect(event.source).toBe('orders-service');
  });

  test('ids are database keys as text, quantities split by item type', () => {
    const { payload } = orderEvent('order_paid', order);
    expect(payload).toMatchObject({ order_id: '42', customer_id: '3', status: 'PAID', ticket_qty: 2, merch_qty: 1 });
    expect(payload.lines.map((l) => [l.product_id, l.sku])).toEqual([['1', null], ['5', '5']]);
    expect(payload.total_cents).toBe(payload.lines.reduce((s, l) => s + l.quantity * l.unit_price_cents, 0));
  });

  test('the email is only in order_created', () => {
    expect(orderEvent('order_created', order).payload.customer_email).toBe('sophie.durand@example.com');
    for (const type of ['order_paid', 'order_payment_failed', 'order_cancelled']) {
      expect(JSON.stringify(orderEvent(type, order, { failure_reason: 'x' }))).not.toContain('@');
    }
  });

  test('the check does catch a wrong event (uuid id, missing field)', () => {
    const event = orderEvent('order_paid', order);
    event.payload.order_id = '6f1c2b9e-1d2a-4a7e-9b1f-0c3d4e5f6a7b';
    delete event.payload.lines;
    expect(contractErrors(TOPIC, event).length).toBeGreaterThanOrEqual(2);
  });

  test('every event gets its own event_id', () => {
    expect(orderEvent('order_paid', order).event_id).not.toBe(orderEvent('order_paid', order).event_id);
  });
});

describe('outbox relay', () => {
  test('groups the rows by topic and keeps their order', () => {
    const rows = [
      { topic: 'orders.events', event_key: '1', event: { n: 1 } },
      { topic: 'other', event_key: '9', event: { n: 2 } },
      { topic: 'orders.events', event_key: '1', event: { n: 3 } },
    ];
    expect(toTopicMessages(rows)).toEqual([
      { topic: 'orders.events', messages: [{ key: '1', value: '{"n":1}' }, { key: '1', value: '{"n":3}' }] },
      { topic: 'other', messages: [{ key: '9', value: '{"n":2}' }] },
    ]);
  });
});
