const { paymentEvent, TOPIC } = require('../src/events/paymentEvents');
const { contractErrors } = require('./kafkaContract');

const row = (fields) => ({
  id: 7,
  order_id: 42,
  amount_cents: 15000,
  status: 'accepted',
  reason: null,
  created_at: new Date(),
  ...fields,
});

describe('payments.events follow the Kafka contract', () => {
  test('accepted payment -> payment_authorized', () => {
    const event = paymentEvent(row());
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event).toMatchObject({ event_type: 'payment_authorized', key: '42', source: 'payment-service' });
    expect(event.payload).toMatchObject({ payment_id: '7', order_id: '42', amount_cents: 15000, status: 'AUTHORIZED' });
  });

  test('refused payment -> payment_refused with its reason', () => {
    const event = paymentEvent(row({ status: 'refused', reason: 'amount_over_limit', amount_cents: 25000 }));
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event.event_type).toBe('payment_refused');
    expect(event.payload).toMatchObject({ status: 'REFUSED', refusal_reason: 'amount_over_limit' });
  });
});
