# ADR-002 : MongoDB pour le catalogue

- Statut : accepté (2026-12-15)
- Volet : 1, bases de données (base NoSQL)

## Contexte

Le catalogue mélange des places de concert (artiste, salle, date, catégorie de siège) et du
merchandising (tailles, couleurs, contenance). Les attributs changent d'une catégorie à l'autre et
le gestionnaire du catalogue doit pouvoir en ajouter sans migration. Le catalogue est surtout lu,
peu écrit, et exposé en GraphQL.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| **MongoDB, un document par produit** | attributs libres par catégorie, le document correspond à la réponse GraphQL | pas de clé étrangère vers le stock ; transactions multi-documents seulement avec un replica set |
| PostgreSQL + colonne `JSONB` | une seule base, transactions | mélange deux modèles dans un même schéma ; moins naturel pour un catalogue souple |
| PostgreSQL, tables EAV | relationnel pur | requêtes lourdes, illisible |

## Décision

MongoDB 8, base `market`, collection `products`, servie par `catalog-service` (GraphQL). Le lien
avec le stock et les commandes passe par `product_id` (entier), vérifié dans le code : un produit
déjà commandé ne peut pas être supprimé, seulement archivé.

Côté CAP : un serveur seul, donc pas de partition réseau à arbitrer. Avec un replica set,
MongoDB est CP (écritures `majority`). Entre le catalogue et les autres services, la cohérence
est BASE : les changements partent dans Kafka (`catalog.events`).

## Conséquences

- Positives : un nouvel attribut ne demande aucune migration, et la réponse GraphQL reprend le
  document tel quel.
- Risque connu : sans replica set, il n'y a pas de transaction entre le produit et l'outbox.
  L'événement est écrit juste après le produit, et un crash entre les deux perdrait cet
  événement. Le batch recopie chaque nuit tout le catalogue dans le lakehouse, ce qui comble le
  trou côté données.
- Plan B : passer MongoDB en replica set à un nœud (`--replSet`) et écrire le produit et
  l'événement dans une même transaction. Le code de l'outbox ne change pas.
