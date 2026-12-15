const { stockEvent, TOPIC } = require('../src/events/inventoryEvents');
const { contractErrors } = require('./kafkaContract');

// rows of stockRepository.snapshots after the movement
const concert = { product_id: 3, warehouse_id: null, quantity: 30, reserved: 4, sold: 306, warehouse_capacity: null, warehouse_units: null };
const merch = { product_id: 8, warehouse_id: 2, quantity: 40, reserved: 1, sold: 9, warehouse_capacity: 1500, warehouse_units: 915 };

describe('inventory.events follow the Kafka contract', () => {
  test.each(['reserved', 'sold', 'released'])('seats_%s', (action) => {
    const event = stockEvent(action, { productId: 3, quantity: 2 }, concert, 42);
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event.event_type).toBe(`seats_${action}`);
    expect(event.key).toBe('3'); // concert: key = product_id
  });

  test.each(['reserved', 'sold', 'released', 'restocked'])('merch_%s', (action) => {
    const event = stockEvent(action, { productId: 8, quantity: 1 }, merch, action === 'restocked' ? null : 42);
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event.event_type).toBe(`merch_${action}`);
    expect(event.key).toBe('2'); // merch: key = warehouse_id
  });

  test('concert snapshot: capacity = free + reserved + sold, fill rate of the seats taken', () => {
    const { payload } = stockEvent('sold', { productId: 3, quantity: 2 }, concert, 42);
    expect(payload).toMatchObject({ kind: 'concert', capacity: 340, sold: 306, reserved: 4, order_id: '42' });
    expect(payload.fill_rate).toBeCloseTo(310 / 340, 4);
  });

  test('merch snapshot: stock left, threshold and warehouse load', () => {
    const { payload } = stockEvent('sold', { productId: 8, quantity: 1 }, merch, 42);
    expect(payload).toMatchObject({
      kind: 'merch', sku: '8', warehouse_id: '2', sku_available: 40, low_stock_threshold: 50,
      warehouse_units: 915, warehouse_capacity: 1500, fill_rate: 0.61,
    });
  });

  test('no restock event for concert seats', () => {
    expect(stockEvent('restocked', { productId: 3, quantity: 10 }, concert)).toBeNull();
  });
});
