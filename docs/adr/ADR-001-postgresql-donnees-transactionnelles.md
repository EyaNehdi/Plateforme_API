# ADR-001 : PostgreSQL pour les commandes, le stock et les paiements

- Statut : accepté (2026-12-15)
- Volet : 1, bases de données (base relationnelle)

## Contexte

Une commande touche trois domaines : la commande, le stock réservé et le paiement. Ni la
survente ni un paiement sans commande ne sont acceptables. Chaque microservice doit posséder ses
données, et nous n'avons qu'une machine de développement.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| **PostgreSQL, un serveur, un schéma et un rôle par service** | ACID, contraintes, `FOR UPDATE`, un seul conteneur à gérer | un seul point de panne, isolation par droits et non par serveur |
| PostgreSQL, un serveur par service | isolation complète | 4 instances à faire tenir dans 7,6 Go de RAM |
| MongoDB pour tout | un seul moteur | transactions multi-documents seulement avec un replica set ; pas de clés étrangères |

## Décision

PostgreSQL 18, un schéma par service (`auth`, `orders`, `inventory`, `payments`, plus
`analytics` pour le streaming). Chaque service a son rôle et ne peut ni lire ni écrire le schéma
d'un autre. Les services communiquent par API (Saga) et par événements Kafka, jamais par SQL.

Côté CAP : chaque base est CP. Une écriture est validée ou refusée, jamais à moitié. Entre les
services, la cohérence est BASE : la Saga réserve le stock, paie, puis confirme. En cas
d'échec, elle compense (stock rendu, commande en échec).

## Conséquences

- Positives : le stock ne passe jamais sous zéro (verrou de ligne). Chaque événement est écrit
  dans la même transaction que la donnée (outbox, ADR-006). Le schéma de chaque service est
  versionné dans `db/init`.
- Mesures : l'index `order_items(order_id)` fait passer la lecture d'une commande de 87 ms à
  0,27 ms sur 1 M de lignes (`docs/perf/explain_order_items.txt`). `analytics.kpi_minute` est
  partitionnée par mois, et une requête sur un mois ne lit qu'une partition.
- Risques : un serveur unique. Plan B : `pg-backup` fait un `pg_dump` quotidien vers MinIO,
  gardé 14 jours. `backup.sh restore-test` vérifie la restauration (22 tables, mêmes nombres de
  lignes). En production, il faudrait un réplica en streaming et un serveur par domaine.
