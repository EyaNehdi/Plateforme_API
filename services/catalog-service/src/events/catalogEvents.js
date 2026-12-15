const { envelope } = require('./envelope');

const TOPIC = 'catalog.events';

// "Zénith Paris" -> "zenith-paris"
const slug = (text) =>
  text
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-|-$/g, '');

// doc = product document of MongoDB; changed = names of the fields of an update
function productEvent(eventType, doc, changed) {
  const concert = doc.category === 'Billetterie';
  const payload = { product_id: String(doc.product_id), kind: concert ? 'concert' : 'merch' };
  if (concert && doc.attributes?.salle) payload.venue_id = slug(doc.attributes.salle);
  if (changed) payload.changed = changed;
  return envelope(eventType, doc.product_id, payload); // key = product_id
}

module.exports = { productEvent, TOPIC, slug };
