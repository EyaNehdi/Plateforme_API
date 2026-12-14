// Run by the mongo container on its first start only (empty volume), like db/init for PostgreSQL.
// Creates the login of catalog-service, the indexes and the dev products.

const market = db.getSiblingDB('market');

market.createUser({
  user: 'catalog_svc',
  pwd: process.env.CATALOG_DB_PASSWORD,
  roles: [{ role: 'readWrite', db: 'market' }],
});

market.catalog.createIndex({ product_id: 1 }, { unique: true, name: 'product_id_unique' });
market.catalog.createIndex({ category: 1 }, { name: 'category' });
market.catalog.createIndex({ status: 1 }, { name: 'status' });
market.catalog.createIndex(
  { name: 'text', description: 'text' },
  { name: 'search_name_description', weights: { name: 3, description: 1 }, default_language: 'french' },
);

// Same product_id as inventory.stock in db/init/05_seed.sql
//   1-4  : concert seat categories (no warehouse)
//   5-12 : merch
const now = new Date();
const product = (product_id, name, category, price_cents, attributes, extra = {}) => ({
  product_id,
  name,
  category,
  price_cents,
  status: 'active',
  tags: [],
  description: null,
  attributes,
  indexed_at: now,
  ...extra,
});

market.catalog.insertMany([
  product(1, 'Fosse - Nuit Électrique', 'Billetterie', 6900,
    { artiste: 'Nuit Électrique', salle: 'Zénith Paris', ville: 'Paris', date: '2027-03-14T20:00:00Z', placement: 'debout' },
    { tags: ['concert', 'paris'], description: 'Place debout en fosse, ouverture des portes 18h30.' }),
  product(2, 'Carré Or - Nuit Électrique', 'Billetterie', 9900,
    { artiste: 'Nuit Électrique', salle: 'Zénith Paris', ville: 'Paris', date: '2027-03-14T20:00:00Z', placement: 'assis' },
    { tags: ['concert', 'paris', 'premium'], description: 'Places assises au plus près de la scène.' }),
  product(3, 'Gradins - Les Lignes Claires', 'Billetterie', 4500,
    { artiste: 'Les Lignes Claires', salle: 'Halle Tony Garnier', ville: 'Lyon', date: '2027-04-02T20:30:00Z', placement: 'assis' },
    { tags: ['concert', 'lyon'] }),
  product(4, 'Balcon - Orchestre Mistral', 'Billetterie', 3500,
    { artiste: 'Orchestre Mistral', salle: 'Zénith Lille', ville: 'Lille', date: '2027-05-21T19:30:00Z', placement: 'assis' },
    { tags: ['concert', 'lille'] }),
  product(5, 'T-shirt tournée 2027', 'Textile', 2500,
    { tailles: ['S', 'M', 'L', 'XL'], couleur: 'noir', matiere: 'coton bio' },
    { tags: ['merch', 'tournee'], description: 'T-shirt officiel de la tournée, dates au dos.' }),
  product(6, 'Hoodie Nuit Électrique', 'Textile', 5500,
    { tailles: ['M', 'L', 'XL'], couleur: 'bleu nuit' },
    { tags: ['merch'] }),
  product(7, 'Casquette brodée', 'Accessoires', 1900, { couleur: 'beige', taille_unique: true }, { tags: ['merch'] }),
  product(8, 'Poster édition limitée', 'Accessoires', 900, { format_cm: '50x70', numerote: true }, { tags: ['merch', 'collector'] }),
  product(9, 'Vinyle live Zénith', 'Musique', 3000, { format: '33 tours', duree_min: 62, pistes: 14 },
    { tags: ['merch', 'vinyle'], description: 'Enregistrement live du concert de Paris.' }),
  product(10, 'Tote bag', 'Accessoires', 1500, { couleur: 'naturel', matiere: 'coton' }, { tags: ['merch'] }),
  product(11, 'Mug logo', 'Accessoires', 1200, { contenance_ml: 350 }, { tags: ['merch'] }),
  product(12, 'Programme tournée 2025', 'Accessoires', 800, { pages: 48 },
    { status: 'inactive', tags: ['merch'], description: 'Ancienne tournée, archivé.' }),
]);

// next createProduct gets 13
market.counters.insertOne({ _id: 'product_id', seq: 12 });
