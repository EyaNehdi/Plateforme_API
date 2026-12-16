# Comment fonctionne Market

Market vend des billets de concert et du merchandising. Le projet couvre les 4 volets demandés :
bases de données, plateforme API, streaming et lakehouse, plus l'observabilité. Les schémas
sont dans `docs/architecture.md`, et chaque choix technique a son ADR dans `docs/adr/`.

## Vue d'ensemble

```
Front React (3000) ──► NGINX (8000) ──► auth, orders, inventory, payment, catalog, dashboard-api
                                             │                                    ▲
                             PostgreSQL ◄────┤ MongoDB (catalogue)                │
                                 │ outbox          │ outbox                       │
                                 ▼                 ▼                              │
                                Kafka (7 topics) ──► Spark Streaming ──► PostgreSQL analytics
                                                          │                       ▲
                                                          ▼                       │
                               MinIO lakehouse (Delta) ◄──► Spark batch (nuit) ───┘
Prometheus + Grafana + Jaeger surveillent l'ensemble.
```

## 1. Bases de données (`db/`)

- **PostgreSQL** (un serveur, port 5433) : un schéma et un rôle par service (`auth`, `orders`,
  `inventory`, `payments`). Un service ne peut pas lire les tables d'un autre. Les contraintes
  (`CHECK quantity >= 0`, clés étrangères) empêchent un stock négatif ou un montant faux.
- **MongoDB** (port 27018) : le catalogue. Chaque produit a des `attributes` libres selon sa
  catégorie. Le lien avec PostgreSQL passe par `product_id`, vérifié dans le code.
- **Schéma `analytics`** : écrit par Spark, lu par le dashboard et Grafana. `kpi_minute` y est
  partitionnée par mois.
- **Sauvegarde** : le conteneur `pg-backup` envoie chaque nuit un `pg_dump` dans MinIO, puis le
  restaure dans une base jetable pour vérifier qu'il est utilisable.
- Les scripts de `db/init` s'exécutent seulement à la création du volume. Pour une base qui
  existe déjà, les changements sont dans `db/migrations`.

## 2. Plateforme API (`gateway/`, `services/`, `contracts/`)

- **NGINX** est la seule porte d'entrée. Pour chaque requête protégée, il demande à
  l'auth-service si le JWT est valide (`auth_request`) et transmet les rôles au service. Il
  limite aussi le débit (30 tentatives de login par minute, 20 requêtes par seconde).
- **auth-service** (Spring Boot) : login, tokens JWT (15 min), refresh, rôles. Chaque refus
  401 ou 403 est écrit dans ses logs.
- **Contrats d'abord** : `contracts/*.yaml` (OpenAPI) et `catalog.v1.graphql`. Chaque service
  Node valide les requêtes entrantes contre son contrat (une requête non conforme reçoit un 400). Swagger est servi sur `/docs`.
- **Une commande, pas à pas (Saga, dans `orders-service`)** :
  1. lire les prix dans le catalogue (le prix ne vient jamais du front) ;
  2. réserver le stock (inventory) ;
  3. payer (payment ; le paiement simulé refuse au-delà de 200 €) ;
  4. confirmer la réservation, ou la libérer si le paiement échoue (compensation).

  La clé `Idempotency-Key` évite qu'un double clic crée deux commandes. Un circuit breaker
  (opossum) coupe les appels vers un service en panne et répond 503 tout de suite.

## 3. Streaming (`kafka/`)

- **Outbox** : chaque service écrit ses événements dans sa table `outbox`, dans la même
  transaction que la donnée. Un relais envoie ensuite ces événements dans Kafka. Aucun événement
  ne se perd, et chacun a un `event_id` unique.
- **Kafka** (KRaft, sans ZooKeeper) : 7 topics. `orders.events`, `payments.events`,
  `inventory.events`, `catalog.events` et `clickstream` reçoivent les événements, `alerts` les
  alertes, et `dlq.events` les messages illisibles. Le format des événements est décrit dans
  `kafka/contracts/events`.
- **Spark Structured Streaming** (`kafka/streaming`) :
  - `kpi_minute` : chiffre d'affaires et commandes par minute ;
  - alertes : pic d'échecs de paiement, achat en rafale (scalping), concert presque complet,
    panier abandonné ;
  - copie brute de tous les événements dans le lakehouse (zone raw).

  Watermark de 2 min, checkpoints dans MinIO et écritures idempotentes : après une panne, Spark
  reprend où il s'était arrêté, sans perte ni doublon.
- **Simulateur** (`kafka/simulator`, port 8090) : joue des visiteurs de la boutique, avec un
  bouton par scénario d'alerte.
- **dashboard-api** (port 3005) : lit `analytics` pour l'écran « Vue d'ensemble ».

## Bonus : email de confirmation d'achat (`services/notification-service`)

- Le service lit `orders.events` dans Kafka. Pour chaque `order_paid`, il demande la commande
  et l'email du client à orders-service, puis le nom des produits au catalogue (GraphQL). Il
  utilise pour cela un token de service.
- Il envoie l'email (texte et HTML) à **Mailpit**, une boîte mail de test locale
  (http://localhost:8025) : aucun email ne sort du PC.
- Une commande dont le paiement échoue n'envoie rien. L'offset Kafka n'est validé qu'après
  l'envoi : si l'envoi échoue, l'événement est retraité. Après un redémarrage, le service
  reprend à son dernier offset et ne renvoie pas les anciens emails.
- Métrique Prometheus : `notification_emails_total{result="sent|skipped|error"}`.

## 4. Lakehouse et batch (`kafka/batch`)

Le lakehouse est un ensemble de tables Delta Lake stockées dans MinIO (`s3a://lakehouse/`), en
4 zones :

| Zone | Contenu |
|---|---|
| raw | copie brute des bases et des topics, par date d'ingestion |
| staging | données typées ; l'email client est remplacé par un code HMAC |
| curated | 34 règles qualité ; les lignes rejetées vont dans `curated/rejects` |
| consumption | ventes par concert, ventes par jour (avec jours fériés et vacances scolaires), taux d'achat de merch |

- Le conteneur `spark-batch` lance le batch chaque nuit à 02:00, et la maintenance Delta
  (`OPTIMIZE`, `VACUUM`) le dimanche. Il n'y a pas d'Airflow (choix expliqué dans l'ADR-004).
- La barrière qualité ne publie pas la zone consumption si un jeu important a plus de 5 % de
  rejets.
- Résultats dans PostgreSQL : `analytics.batch_runs`, `quality_report`, `data_catalog`,
  `daily_sales`…
- Commandes utiles : `run.sh run | maintenance | history <jeu> | timetravel <jeu> <version> |
  restore <jeu> <version>`.

## 5. Observabilité (`observability/`)

- **Prometheus** (9090) lit les métriques :
  - de tous les services : requêtes, latence, erreurs, circuit breaker, outbox en attente ;
  - de NGINX, de Kafka et de Spark.

  Il porte 9 alertes, par exemple service arrêté, taux d'erreur, lag Kafka ou batch en échec.
- **Grafana** (3006) a 2 tableaux de bord déjà configurés : un technique et un métier, qui
  inclut le batch.
- **Jaeger** (16686) montre les traces OpenTelemetry : une commande se suit à travers les 4
  services, et chaque ligne de log porte `trace=<id>`.
- L'onglet « Observabilité » du front reprend ces informations.

## 6. Sécurité

- Les secrets ne sont que dans les `.env`, générés par `scripts/init-env.js` et ignorés par git.
- Chaque composant a son propre compte, avec seulement les droits dont il a besoin :
  - un rôle PostgreSQL par service ;
  - `lakehouse_reader` en lecture seule ;
  - `spark_lakehouse` et `backup_writer`, chacun limité à son bucket MinIO.
- Les services s'appellent entre eux avec une clé de service. Les rôles utilisateurs sont
  `admin`, `catalog_manager`, `analyst` et `logistics`.

## 7. Où est quoi

| Dossier | Contenu |
|---|---|
| `contracts/` | contrats OpenAPI et GraphQL |
| `services/` | auth (Java), orders, inventory, payment, catalog, dashboard-api (Node) |
| `frontend/` | front React |
| `gateway/` | configuration NGINX |
| `db/` | création des bases, migrations, test de performance |
| `kafka/` | topics, streaming, batch, simulateur, Spark, MinIO |
| `observability/` | Prometheus, alertes, Grafana |
| `ops/backup/` | sauvegarde PostgreSQL |
| `docs/` | architecture, ADR, démo, ce guide |

Tests : `npm test` dans chaque service Node ; tests Python dans `kafka/tests`,
`kafka/streaming/tests` et `kafka/batch/tests`. La CI GitHub lance les tests Node, les
vérifications Prometheus et la construction des images.
