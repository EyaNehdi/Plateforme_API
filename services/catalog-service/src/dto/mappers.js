// MongoDB keeps the snake_case names of the data model, the API uses camelCase
const toProduct = (doc) =>
  doc && {
    productId: doc.product_id,
    name: doc.name,
    category: doc.category,
    priceCents: doc.price_cents,
    status: doc.status,
    tags: doc.tags || [],
    description: doc.description ?? null,
    attributes: doc.attributes ?? {},
    indexedAt: doc.indexed_at ?? null,
  };

function toDocument(input) {
  const doc = {};
  if (input.name !== undefined) doc.name = input.name.trim();
  if (input.category !== undefined) doc.category = input.category.trim();
  if (input.priceCents !== undefined) doc.price_cents = input.priceCents;
  if (input.tags !== undefined) doc.tags = input.tags;
  if (input.description !== undefined) doc.description = input.description;
  if (input.attributes !== undefined) doc.attributes = input.attributes;
  return doc;
}

module.exports = { toProduct, toDocument };
