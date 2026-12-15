const { productEvent, TOPIC, slug } = require('../src/events/catalogEvents');
const { contractErrors } = require('./kafkaContract');

const seat = {
  product_id: 1,
  name: 'Fosse - Nuit Électrique',
  category: 'Billetterie',
  price_cents: 6900,
  status: 'active',
  attributes: { salle: 'Zénith Paris', ville: 'Paris' },
};
const tshirt = { product_id: 5, name: 'T-shirt tournée 2027', category: 'Textile', price_cents: 2500, status: 'active', attributes: {} };

describe('catalog.events follow the Kafka contract', () => {
  test.each(['product_created', 'product_updated', 'product_archived'])('%s', (type) => {
    const event = productEvent(type, tshirt, type === 'product_updated' ? ['price_cents'] : undefined);
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event.key).toBe('5');
  });

  test('a seat category is a concert, with the venue of its room', () => {
    const event = productEvent('product_created', seat);
    expect(contractErrors(TOPIC, event)).toEqual([]);
    expect(event.payload).toEqual({ product_id: '1', kind: 'concert', venue_id: 'zenith-paris' });
  });

  test('an update lists the changed fields', () => {
    expect(productEvent('product_updated', tshirt, ['price_cents', 'tags']).payload.changed).toEqual(['price_cents', 'tags']);
  });

  test('venue ids have no accents or spaces', () => {
    expect(slug('Halle Tony Garnier')).toBe('halle-tony-garnier');
  });
});
