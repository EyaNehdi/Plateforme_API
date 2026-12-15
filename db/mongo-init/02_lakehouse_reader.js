// Login lakehouse_reader : le batch Spark (kafka/batch) copie le catalogue dans la zone raw.
// Lecture seule sur la base market. Exécuté au premier démarrage du volume mongodata, après 01_catalog.js.
db.getSiblingDB('market').createUser({
  user: 'lakehouse_reader',
  pwd: process.env.LAKEHOUSE_READER_PASSWORD,
  roles: [{ role: 'read', db: 'market' }],
});
