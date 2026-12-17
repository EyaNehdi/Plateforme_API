# Market : description complète du projet (source pour la rédaction du rapport)

Ce document décrit en détail ce qui a été construit, comment et pourquoi. Il sert de matière
première pour rédiger le dossier technique. Tous les chiffres viennent des bases, des API, de
Kafka ou de mesures faites sur la plateforme qui tourne (relevés du 15 au 17/12/2026). Ce sont
des données de développement, pas de production. Quand quelque chose n'a pas été fait ou reste
limité, c'est écrit explicitement : il ne faut pas le présenter comme fait.

Documents complémentaires dans le dépôt :

| Document | Contenu |
|---|---|
| `docs/architecture.md` | schémas Mermaid (couches, Saga, zones du lakehouse, modèle de données) |
| `docs/adr/ADR-001` à `ADR-007` | une fiche par choix technique |
| `docs/demo.md` | scénario de démonstration |
| `docs/fonctionnement.md` | version courte de ce document |
| `docs/lancer-le-projet.md` | installation |
| `kafka/docs/P3_phase2_journal.md` | journal détaillé du streaming (tests de panne) |
| `docs/perf/explain_order_items.txt` | mesure EXPLAIN de l'index |

---

## 1. Contexte et objectifs

**Le cas.** Market vend des billets de concert (catégories de places par concert : fosse, carré
or, gradins…) et du merchandising (t-shirts, vinyles, gourdes…). L'équipe Market doit pouvoir :

- passer des commandes fiables, sans survente ni paiement sans commande ;
- gérer un catalogue dont les produits n'ont pas tous les mêmes caractéristiques ;
- suivre les ventes et les incidents en temps réel ;
- analyser l'historique ;
- protéger les données personnelles des clients.

**Le cadre.** Il s'agit d'un projet de fin de semestre qui couvre quatre modules :

1. bases de données ;
2. plateforme API et microservices ;
3. streaming ;
4. data lake et lakehouse.

Chaque volet a des livrables minimaux. On attend une architecture argumentée (ADR), un prototype
fonctionnel qui démarre en une commande, un dossier technique de 15 à 25 pages, et une soutenance
de 20 à 30 minutes avec démonstration en direct.

**Contraintes réelles du projet.**

- Une seule machine de développement : Windows, Docker Desktop sur WSL2, 12 CPU et 7,6 Go de
  RAM pour Docker. La plateforme complète occupe environ 5 Go.
- Tout tourne en conteneurs Docker, décrits dans un unique `docker-compose.yml` (28 services, dont 2 d'initialisation qui s'arrêtent après le démarrage).
- Aucun secret dans le dépôt : tout est dans des fichiers `.env` générés localement par
  `scripts/init-env.js`, avec des mots de passe aléatoires.
- Les chiffres montrés au jury doivent venir des vraies données, sans valeur codée en dur.

---

## 2. Architecture d'ensemble

### 2.1 Les couches

| Couche | Composants |
|---|---|
| Consommateurs | front React (port 3000), Grafana (3006), simulateur de boutique (8090) |
| Accès | passerelle NGINX (8000) : JWT via `auth_request`, limitation de débit, routage |
| Services | auth-service (Spring Boot) ; orders (3001), inventory (3002), payment (3003), catalog (3004, GraphQL), dashboard-api (3005), notification-service (3007), tous en Node.js 22 / Express 5 |
| Données opérationnelles | PostgreSQL 18 (un schéma par service) ; MongoDB 8 (catalogue) |
| Ingestion et traitement | Kafka 3.8 (KRaft, 7 topics) ; Spark 3.5.3 Structured Streaming ; Spark batch de nuit |
| Stockage analytique | MinIO (S3) avec Delta Lake 3.2.1, 4 zones ; schéma PostgreSQL `analytics` |
| Observabilité (transverse) | Prometheus, Grafana, Jaeger (OpenTelemetry), exporters NGINX et Kafka |
| Exploitation | `pg-backup` (sauvegarde quotidienne), `spark-batch` (planificateur), Mailpit (emails de test) |

### 2.2 Flux principaux

1. **Commande.** Le front envoie la commande à NGINX. NGINX fait vérifier le JWT par
   auth-service, puis transmet à orders-service, qui orchestre la Saga avec catalog, inventory
   et payment. Chaque service écrit ses événements dans son outbox, et un relais les publie dans
   Kafka.
2. **Temps réel.** Kafka alimente Spark Structured Streaming, qui écrit dans `analytics.*`
   (KPI à la minute, alertes) et dans la zone raw du lakehouse. Le dashboard-api et Grafana
   lisent `analytics`, et le front affiche les KPI et les alertes.
3. **Batch de nuit.** Spark lit PostgreSQL et MongoDB (compte en lecture seule) ainsi que le
   jeu externe, puis fait passer les données par raw, staging, curated et consumption. Les
   agrégats sont recopiés dans `analytics.*` pour Grafana.
4. **Notification (bonus).** L'événement `order_paid` arrive dans Kafka. notification-service
   le lit, récupère les détails de la commande par API, et envoie l'email à Mailpit.
5. **Sauvegarde.** `pg_dump` chaque nuit vers MinIO, suivi d'un test de restauration
   automatique.

---

## 3. Volet 1 : bases de données

### 3.1 Choix des moteurs

- **PostgreSQL 18** pour tout ce qui est transactionnel : authentification, commandes, stock,
  paiements (ADR-001). Raisons :
  - transactions ACID ;
  - contraintes `CHECK` et clés étrangères ;
  - verrous de ligne (`SELECT … FOR UPDATE`) pour éviter la survente.
- **MongoDB 8** pour le catalogue (ADR-002). Un billet a un artiste, une salle, une date et une
  catégorie de place ; un t-shirt a des tailles et une couleur ; une gourde a une contenance.
  Le champ `attributes` est libre selon la catégorie, et on peut ajouter un attribut sans
  migration.

### 3.2 Organisation PostgreSQL

- **Un seul serveur, un schéma et un rôle par service** : `auth`, `orders`, `inventory`,
  `payments`. Un service ne peut ni lire ni écrire le schéma d'un autre (droits PostgreSQL). Les
  services ne se parlent que par API (Saga) et par événements, jamais par SQL.
- **Le schéma `analytics`** est écrit par Spark (rôle `analytics_writer`) et lu par
  dashboard-api et Grafana (rôle `analytics_reader`).
- **Comptes dédiés en lecture seule** : `lakehouse_reader`, pour le batch. Il a `SELECT` sur 6
  tables précises seulement, `default_transaction_read_only = on`, et un `statement_timeout` de
  5 min.
- **Tables principales** :

  | Schéma | Tables |
  |---|---|
  | `auth` | `users`, `roles`, `user_roles` |
  | `orders` | `customers` (id, name, email unique), `orders`, `order_items`, `outbox` |
  | `inventory` | `warehouses` (capacity_units), `stock`, `reservations`, `outbox` |
  | `payments` | `payments`, `outbox` |

  Détail des colonnes importantes :
  - `orders.orders` : statut contraint à `pending`, `paid`, `preparing`, `payment_failed`,
    `delivered` ou `cancelled` ; `total_cents >= 0` ; `idempotency_key` unique.
  - `orders.order_items` : `quantity > 0`, `unit_price_cents >= 0`, `item_type` égal à TICKET
    ou MERCH, unicité de (order_id, product_id).
  - `inventory.stock` : `product_id` en clé primaire, `quantity >= 0`.
  - `payments.payments` : `order_id` unique, statut `accepted` ou `refused`.
- **Les montants sont en centimes (entiers)** dans les deux bases, pour éviter les erreurs
  d'arrondi.
- **Liens entre domaines** : il n'y a pas de clé étrangère entre services. `product_id` (vers
  MongoDB) et `order_id` (vers payments et inventory) sont vérifiés par le code. Exemple : le
  catalogue refuse de supprimer un produit déjà commandé, il faut l'archiver.
- **Scripts versionnés** : `db/init/*.sql` et `*.sh` sont exécutés à la création du volume. Les
  changements sur une base existante sont dans `db/migrations/`.

### 3.3 MongoDB

- Base `market`, collection `catalog` : 14 produits au moment du relevé, plus une collection
  `outbox` et une collection `counters`.
- `product_id` est un entier, généré par la collection `counters`, pour rester compatible avec
  PostgreSQL.
- Le compte `catalog_svc` sert au service. Le compte `lakehouse_reader` a le rôle `read` sur
  `market`, pour le batch.
- Limite connue : MongoDB tourne sur un seul nœud, sans replica set, donc sans transaction
  multi-documents (voir §5.2).

### 3.4 Indexation (mesurée)

- Index existants sur `orders(customer_id)`, `orders(created_at DESC)`, `orders(status)`,
  `order_items(product_id)`, `payments(status)` et `payments(created_at DESC)`.
- **Index ajouté après mesure** : `order_items(order_id)`. Chaque détail de commande lit les
  lignes d'une commande, et cette colonne n'avait pas d'index.
- Protocole (`db/perf/explain_order_items.sql`) :
  - base jetable `market_perf` avec 1 million de lignes ;
  - `EXPLAIN (ANALYZE, BUFFERS)` avant et après l'index ;
  - la base est supprimée à la fin.
- **Résultat** (`docs/perf/explain_order_items.txt`) :
  - avant : Parallel Seq Scan, **87,4 ms**, 7 353 blocs lus ;
  - après : Index Scan, **0,27 ms**, 4 blocs ;
  - l'index pèse 17 Mo pour une table de 57 Mo.

### 3.5 Partitionnement

- **`analytics.kpi_minute`** reçoit une ligne par minute, sans fin. Elle est partitionnée
  **par mois** (`PARTITION BY RANGE (window_start)`), avec des partitions créées de 2026-12 à
  2027-12 et une partition `kpi_minute_default`.
- **Effet vérifié** : une requête sur décembre 2026 ne lit que `kpi_minute_2026_12` (élagage de
  partitions visible dans l'EXPLAIN). Un mois ancien se purge par un `DROP` de sa partition,
  sans `DELETE` massif.
- **Migration à chaud** (`db/migrations/2026-12-15_kpi_minute_partitioned.sql`), en une
  transaction :
  1. renommer l'ancienne table ;
  2. créer la table partitionnée et ses partitions ;
  3. copier les données ;
  4. réappliquer les droits ;
  5. contrôler le nombre de lignes ;
  6. supprimer l'ancienne table.

  Sur la base de dev : 21 lignes et 477 commandes payées, identiques avant et après.
- **Choix** : on a partitionné `kpi_minute` plutôt que `orders.orders`. Les commandes sont peu
  nombreuses et lues par identifiant, alors que `kpi_minute` est la table qui grossit avec le
  temps et qu'on interroge par période.

### 3.6 Sauvegarde et restauration

Conteneur `pg-backup` (`ops/backup/`), image `postgres:18-alpine` avec curl.

- **Sauvegarde** :
  - chaque nuit à 01:00 UTC, `pg_dump -Fc -Z6` de la base `market` ;
  - envoi vers MinIO, bucket `backups/postgres/`, sous deux noms : un fichier horodaté et
    `latest.dump` ;
  - l'envoi utilise `curl --aws-sigv4` avec le compte `backup_writer`, qui n'a accès qu'au
    bucket `backups` (List, Get, Put) ;
  - une règle de cycle de vie MinIO supprime les fichiers après 14 jours.
- **Test de restauration automatique** (`backup.sh restore-test`) :
  1. télécharger le dernier dump ;
  2. créer une base jetable `market_restore_test` et y faire `pg_restore --exit-on-error` ;
  3. comparer le nombre de lignes de chaque table avec la vraie base ;
  4. supprimer la base jetable.

  Mesure : **1 s, 22 tables comparées, tables des services identiques**. Seules les tables
  `analytics` peuvent différer légèrement, car le streaming continue d'écrire pendant le test.
- **Restauration réelle** : `pg_restore --clean --if-exists -d market latest.dump`.

---

## 4. Volet 2 : plateforme API et microservices

### 4.1 Découpage

| Service | Technologie | Données | Rôle |
|---|---|---|---|
| auth-service | Java, Spring Boot | PostgreSQL `auth` | login, JWT, refresh, tokens de service, gestion des rôles |
| orders-service | Node.js / Express | PostgreSQL `orders` | commandes, clients, Saga |
| inventory-service | Node.js / Express | PostgreSQL `inventory` | stock, réservations, entrepôts |
| payment-service | Node.js / Express | PostgreSQL `payments` | paiement simulé (refus au-delà de 200 €) |
| catalog-service | Node.js / Apollo GraphQL | MongoDB | produits, attributs, archivage |
| dashboard-api | Node.js / Express | PostgreSQL `analytics` (lecture seule) | KPI et alertes du temps réel |
| notification-service | Node.js, consommateur Kafka | aucune | email de confirmation (bonus) |
| frontend | React | aucune | back-office à 5 onglets |

### 4.2 API définies par contrat et versionnées

- **Contrats écrits avant le code**, dans `contracts/` : `orders.v1.yaml`,
  `inventory.v1.yaml`, `payments.v1.yaml` et `dashboard.v1.yaml` (OpenAPI 3), plus
  `catalog.v1.graphql` (schéma GraphQL).
- **Versionnement dans l'URL** (`/v1/...`).
- **Validation** : chaque service REST valide les requêtes entrantes contre son contrat avec
  `express-openapi-validator`, et une requête non conforme reçoit une erreur 400. Les réponses
  ne sont pas validées (`validateResponses: false`).
- **Documentation** : Swagger UI sur `/docs` de chaque service REST.
- **GraphQL** : requêtes `products(filter, limit, offset)`, `product(productId)` et
  `productsByIds` (utilisée par orders pour récupérer les prix en un appel) ; mutations
  `createProduct`, `updateProduct`, `archiveProduct` et `deleteProduct`.
- **Événements Kafka** : leurs contrats sont des schémas JSON dans `kafka/contracts/events`. Une
  enveloppe commune contient `event_id`, `event_type`, `event_version`, `occurred_at`,
  `source`, `key` et `payload`. Ces contrats sont testés en CI.

### 4.3 Passerelle NGINX (ADR-005)

- **Un seul point d'entrée**, le port 8000.
- **Contrôle du token** : chaque route protégée fait un `auth_request` vers
  `auth-service /v1/auth/verify`. auth-service vérifie le JWT et renvoie l'utilisateur et ses
  rôles. Le service vérifie aussi le token lui-même, car il peut être appelé directement par un
  autre service.
- **Limitation de débit** (`limit_req`) : 30 requêtes par minute et par IP sur le login, contre
  la force brute ; 20 requêtes par seconde sur l'API.
- **Routes de supervision en lecture seule** : santé de chaque service
  (`/v1/platform/health/<service>`) et métriques Prometheus (`/v1/platform/metrics/*`, GET
  uniquement, authentifiées).
- **Alternatives écartées** :
  - Kong : nécessite une base de données et plus de RAM ;
  - Traefik : le JWT ne s'y fait qu'avec un plugin.

### 4.4 Authentification, rôles et matrice des droits

- **Tokens** : JWT HS256. L'access token dure 15 min ; le refresh token sert à le renouveler.
- **Services entre eux** : un service obtient un token de 5 min avec le rôle `service_account`
  en échangeant son `clientId` et sa clé (`/v1/auth/service-token`). Les clés sont dans
  `SERVICE_API_KEYS`, côté auth-service.
- **Comptes de démo** : admin, catalog_manager, analyst et logistics. Les mots de passe sont
  dans `.env`.
- **Traçabilité** : chaque refus 401 ou 403 est écrit dans les logs, avec la date,
  l'utilisateur, ses rôles et l'action demandée.
- **Matrice des droits** (extraite des `x-roles` des contrats) :

| Opération | admin | catalog_manager | analyst | logistics | service_account |
|---|---|---|---|---|---|
| Créer une commande `POST /v1/orders` | ✓ | | | | ✓ |
| Lire les commandes | ✓ | | ✓ | ✓ | ✓ |
| Statistiques des commandes | ✓ | ✓ | ✓ | ✓ | |
| Changer le statut d'une commande | ✓ | | | | |
| Liste des clients (avec email) | ✓ | | | | ✓ |
| Lire le stock | ✓ | ✓ | ✓ | ✓ | ✓ |
| Créer ou modifier le stock | ✓ | | | ✓ | ✓ |
| Supprimer une ligne de stock | ✓ | | | | ✓ |
| Réserver, libérer ou confirmer du stock | ✓ | | | | ✓ |
| Entrepôts | ✓ | | ✓ | ✓ | |
| Créer un paiement | | | | | ✓ |
| Lire les paiements | ✓ | | | | ✓ |
| Dashboard (KPI, alertes, flux) | ✓ | ✓ | ✓ | ✓ | |
| Modifier le catalogue (GraphQL) | ✓ | ✓ | | | |

### 4.5 Saga de commande, idempotence et résilience

**Les étapes d'une commande**, orchestrées par orders-service :

1. lire les prix et les types dans le catalogue (`productsByIds`) : le prix ne vient jamais du
   front ;
2. créer la commande au statut `pending` ;
3. réserver le stock (inventory). Si le stock manque, la commande passe en échec (rupture) ;
4. payer (payment). Le paiement simulé refuse les montants supérieurs à 200 €, ce qui permet de
   démontrer la compensation ;
5. si le paiement est accepté : confirmer la réservation, et la commande passe à `paid` ;
6. si le paiement est refusé : **compensation**. Le stock est libéré et la commande passe à
   `payment_failed`.

**Mécanismes autour de la Saga** :

- **Idempotence** : l'en-tête `Idempotency-Key`, stocké avec une contrainte d'unicité, fait
  qu'une même demande envoyée deux fois ne crée qu'une commande et ne réserve qu'une fois.
- **Reprise** : le job `recoverStuckOrders` termine les Saga arrêtées au milieu (crash
  d'orders-service, ou service indisponible pendant la compensation). C'est le paiement qui
  décide : s'il a été accepté, le stock est confirmé et la commande passe à `paid` ; s'il a été
  refusé ou n'existe pas, le stock est libéré. Chaque appel est idempotent.
- **Circuit breaker** (opossum) sur les appels sortants :
  - après des échecs répétés, le circuit s'ouvre et les appels échouent tout de suite (503) au
    lieu d'attendre les délais d'expiration ;
  - il se referme seul environ 15 s après le retour du service ;
  - son état est exposé en métrique et visible dans Grafana et dans le front.

**Démontré en direct** : arrêter inventory-service fait échouer la première commande après les
délais d'expiration, puis les suivantes immédiatement (« circuit breaker open »). Le front
affiche alors Stock « Coupé » et Commandes « Dégradé ».

**Données au relevé du 17/12** :

- 278 commandes : 201 payées, 15 en échec de paiement, 60 annulées, 1 en préparation,
  1 livrée ;
- 30 clients ;
- 337 lignes de commande (266 billets, 71 merch) ;
- 218 paiements.

### 4.6 Front-end

Application React : un back-office à 5 onglets dont l'affichage dépend du rôle.

| Onglet | Contenu |
|---|---|
| Vue d'ensemble | KPI du jour et commandes par heure, venant de dashboard-api (Spark) ; si dashboard-api ne répond pas, `/v1/orders/stats` prend le relais ; alertes temps réel |
| Commandes | liste, détail, création (admin) |
| Catalogue | liste ; création, modification et archivage selon le rôle ; attributs libres |
| Logistique | remplissage des entrepôts (alerte au-delà de 90 %), modification des quantités (logistics) |
| Observabilité | état des services, req/s, latence p95, erreurs 5xx, ligne du pipeline Kafka → Spark, alertes Prometheus, liens vers les outils |

---

## 5. Volet 3 : streaming

### 5.1 Kafka

- **Version et mode** : Kafka 3.8.1 en mode KRaft (sans ZooKeeper), un broker.
- **Données persistantes** : le volume nommé `kafka_kafka-data` est protégé ; il ne faut jamais
  lancer `docker compose down -v`.
- **Les 7 topics** :

| Topic | Partitions | Rétention | Contenu |
|---|---|---|---|
| `orders.events` | 3 | 30 j | `order_created`, `order_paid`, `order_payment_failed`, `order_out_of_stock`, `order_cancelled` |
| `payments.events` | 3 | 30 j | `payment_authorized`, `payment_refused` |
| `inventory.events` | 3 | 30 j | `seats_*` (billets) et `merch_*` (entrepôts) : `reserved`, `sold`, `released`, `restocked` |
| `catalog.events` | 1 | 30 j | `product_created`, `product_updated`, `product_archived` |
| `clickstream` | 3 | 7 j | `page_view`, `add_to_cart`, `checkout_started` (envoyés par le simulateur) |
| `alerts` | 1 | 7 j | alertes produites par Spark |
| `dlq.events` | 1 | 30 j | messages illisibles (dead letter queue) |

- **Clés de partition** : `order_id` pour les commandes, ce qui garde tous les événements d'une
  commande dans l'ordre sur une même partition ; `product_id` ou `warehouse_id` pour le stock.
- **Format des identifiants** (« option a ») : les identifiants d'événements sont les clés des
  bases, écrites en texte (`"42"`). Ce format a été décidé en cours de projet (voir §9).
- **Outils** : Kafka UI (port 8085) pour voir les messages, et kafka-exporter pour Prometheus.

### 5.2 Production des événements : outbox transactionnelle (ADR-006)

**Le problème** : écrire en base puis publier dans Kafka n'est pas atomique. Un crash entre les
deux crée une incohérence entre la base et le flux.

**La solution** :

- Chaque service PostgreSQL écrit l'événement dans sa table `outbox`, **dans la même
  transaction** que la donnée.
- Un relais kafkajs, dans le service, lit les lignes non publiées avec
  `FOR UPDATE SKIP LOCKED`, les envoie à Kafka, puis les marque publiées.
- L'`event_id` est fixé au moment de l'écriture dans l'outbox. Si le relais renvoie un
  événement, il garde donc le même identifiant, et les consommateurs dédoublonnent sur
  `event_id`. La livraison est donc « au moins une fois », avec dédoublonnage.
- Supervision : la jauge `outbox_pending_events` et l'alerte `OutboxBacklog` (plus de 100
  événements en attente).
- Si Kafka est arrêté, rien n'est perdu : les événements attendent dans l'outbox.

**Cas du catalogue (MongoDB sans replica set)** : l'outbox est une collection, écrite juste après
le produit, sans transaction commune. Un crash entre les deux écritures perdrait cet événement.
Ce risque est accepté et documenté : le batch recopie tout le catalogue chaque nuit, ce qui comble
le trou côté données. La solution propre serait un replica set à un nœud.

**Alternatives écartées** :

- publication directe : perte possible d'événements ;
- CDC avec Debezium : Kafka Connect ajouterait environ 1 Go de RAM.

### 5.3 Traitement : Spark Structured Streaming (ADR-007)

**Déploiement**

- Cluster Spark 3.5.3 standalone : 1 master, 1 worker (4 cœurs, 3 Go). Le driver de streaming
  expose son interface sur le port 4040.
- L'application `kafka/streaming/streaming_app.py` lance plusieurs requêtes.

**Les requêtes**

| Requête | Source | Fenêtre | Mode et déclenchement | Sortie |
|---|---|---|---|---|
| `kpi_minute` | `orders.events` | fixe d'1 min | update, toutes les 30 s | upsert dans `analytics.kpi_minute` (`ON CONFLICT (window_start)`) |
| scalping | `order_created` | glissante de 2 min, pas de 30 s, par client | toutes les 10 s | alerte `SCALPING_SUSPECTED` si plus de 4 commandes |
| payment_failures | `payments.events` | fixe d'1 min | toutes les 10 s | `PAYMENT_FAILURE_SPIKE` si plus de 20 % de refus sur au moins 10 paiements |
| inventory | `inventory.events` | glissante d'1 min, pas de 30 s | toutes les 10 s | `CONCERT_NEARLY_SOLD_OUT` (taux de remplissage ≥ 90 %), `MERCH_LOW_STOCK`, `WAREHOUSE_SATURATION` |
| abandoned_cart | `clickstream` | fenêtre de session (2 min d'inactivité) | append | `ABANDONED_CART` |
| bronze_ingest | les 5 topics d'événements | aucune | append, toutes les minutes | zone raw du lakehouse (Delta) |

**Les mécanismes**

- **Watermark de 2 min** : un événement plus en retard que cela est écarté, ce qui borne la
  taille de l'état.
- **Gestion d'état** : fenêtres et sessions sont gardées dans l'état de Spark. Le nombre de
  lignes d'état est visible dans Grafana.
- **Checkpoints dans MinIO** (`s3a://checkpoints/streaming`) : offsets lus, commits et état des
  fenêtres. Si Spark trouve un `offsets/N` sans `commits/N`, il rejoue exactement la même plage
  de messages.
- **Écritures idempotentes** :
  - `kpi_minute` est en upsert qui remplace la ligne (sans additionner) : rejouer donne le
    même résultat ;
  - `alert_id = md5(type | clé | début de fenêtre)` et `ON CONFLICT DO NOTHING` ;
  - l'événement publié dans le topic `alerts` a un `event_id` déterministe (uuid5 de
    l'`alert_id`) ;
  - la zone raw est dédoublonnée sur `event_id`.

  Ensemble, cela donne un résultat « effectivement exactement une fois ».
- **Comportement assumé des fenêtres glissantes** : un même constat peut produire 2 alertes sur
  2 fenêtres qui se chevauchent. Ce n'est pas un doublon, car le début de fenêtre est différent.
  C'est le prix d'une détection plus réactive.

**Volumes au relevé du 17/12** : 384 alertes en base.

| Type d'alerte | Nombre |
|---|---|
| `ABANDONED_CART` | 273 |
| `SCALPING_SUSPECTED` | 80 |
| `WAREHOUSE_SATURATION` | 22 |
| `CONCERT_NEARLY_SOLD_OUT` | 8 |
| `PAYMENT_FAILURE_SPIKE` | 1 |

### 5.4 Tolérance aux pannes : test réalisé

Source : `kafka/docs/P3_phase2_journal.md`, étape H, test répété.

- **Protocole** : envoi de 823 événements ; arrêt volontaire de Spark pendant l'envoi ;
  redémarrage.
- **Résultat** :
  - **823 = 475 + 348**, c'est-à-dire tous les événements traités avant et après la panne ;
  - **0 doublon** ;
  - **289 alertes en base, autant que dans le topic Kafka** ;
  - lag consommateur revenu de 554 à 0.
- **Contrôle de la zone raw** : égalité exacte avec Kafka sur les 5 topics et 0 `event_id` en
  double.

### 5.5 Rendu temps réel

- **dashboard-api** (`contracts/dashboard.v1.yaml`) :
  - `/v1/dashboard/summary` : KPI du jour, somme de `kpi_minute` par jour, en heure de Paris ;
  - `/v1/dashboard/alerts` : alertes récentes ;
  - `/v1/dashboard/stream` : état du pipeline, lu dans `analytics.stream_progress`, alimenté
    par un listener Spark.
- Le front affiche « Source : flux Kafka / Spark Streaming » et les alertes en direct. Le
  retard de bout en bout est d'environ 10 à 30 s (micro-batchs de 10 à 30 s).
- **Simulateur** (`kafka/simulator`, port 8090) : il joue les visiteurs de la boutique, car le
  front est un back-office. Boutons disponibles :
  - trafic continu (un visiteur toutes les ~2 s, la moitié achète, l'autre abandonne son
    panier) ;
  - « rush » : ouverture des ventes sur un concert jusqu'à la quasi-rupture ;
  - « bot » : un même client passe 6 commandes de 4 places en 15 s ;
  - « refusals » : 14 commandes, dont la moitié au-dessus de 200 €.

### 5.6 Rôles et besoins de temps réel (tableau du sujet)

Le sujet propose de relier chaque rôle à son besoin de temps réel. Voici ce qui est en place :

| Rôle | Besoin | Ce qui est en place | Indicateurs disponibles |
|---|---|---|---|
| service_account (paiement) | détecter vite un pic d'échecs | alerte `PAYMENT_FAILURE_SPIKE`, fenêtre d'1 min, déclenchement toutes les 10 s | paiements refusés par minute, alertes |
| admin (exploitation) | savoir en quelques secondes qu'un service ou Kafka est dégradé | Prometheus collecte toutes les 10 s, alerte `ServiceDown` après 30 s ; lag Kafka suivi | cibles en panne, taux de 5xx, lag Spark, outbox en attente |
| logistics | voir la quasi-rupture ou un entrepôt saturé | alertes inventory, fenêtre glissante d'1 min | `CONCERT_NEARLY_SOLD_OUT`, `WAREHOUSE_SATURATION`, remplissage des entrepôts |
| analyst | ventes du jour, paniers abandonnés | `kpi_minute` (30 s), sessions de panier ; analyses historiques par le batch | CA et commandes par minute, `daily_sales`, ventes par concert |
| catalog_manager | voir un changement de prix pris en compte | API classique ; événement `product_updated` | aucun besoin de streaming |

**Limites, à dire honnêtement** :

- Les indicateurs existent dans Grafana, mais ne sont pas organisés en sections par rôle.
- La démonstration « une optimisation fait bouger un indicateur » (par exemple plus de
  partitions, donc moins de lag) n'a pas été préparée.
- La justification « pas de streaming pour catalog_manager, micro-batch suffisant pour
  analyst » reste à écrire dans le rapport.

---

## 6. Volet 4 : data lake et lakehouse

### 6.1 Format et stockage (ADR-003)

- **Delta Lake 3.2.1** sur **MinIO**, bucket `lakehouse`, accédé en S3A depuis Spark. Le
  format apporte des transactions ACID par table, le time travel, `MERGE`, `OPTIMIZE` et
  `VACUUM`.
- **Alternatives écartées** :
  - Apache Iceberg : il faut un service de catalogue en plus ;
  - Parquet seul : ni transaction ni time travel.
- **Image MinIO** : Chainguard, épinglée par digest, car MinIO ne publie plus d'images Docker
  gratuites depuis le 23/10/2025.
- **Comptes MinIO au moindre privilège** : `spark_lakehouse` (buckets `lakehouse` et
  `checkpoints`) et `backup_writer` (bucket `backups`). Aucun job n'utilise le compte root.
  Vérifié : `spark_lakehouse` est refusé sur `backups` et sur l'administration.

### 6.2 Les 4 zones

| Zone | Contenu | Règles |
|---|---|---|
| **raw** | copie brute des tables sources (PostgreSQL via JDBC, MongoDB), des événements Kafka (streaming) et du jeu externe | partitionnée par `ingest_date` ; la partition du jour est réécrite (`replaceWhere`), donc une relance ne crée pas de doublon |
| **staging** | données typées et nettoyées, date de vente en heure de Paris, événements dédoublonnés sur `event_id` | **pseudonymisation** : l'email client est remplacé par `customer_code = HMAC-SHA256(email, clé secrète)`. La clé est hors du dépôt (`PSEUDONYMISATION_KEY`). `staging.customers` ne contient que `customer_id` et `customer_code` |
| **curated** | données conformes aux règles qualité | 34 règles sur 9 jeux ; chaque ligne rejetée va dans `curated/rejects/<jeu>` avec la liste des règles qu'elle viole |
| **consumption** | agrégats métier : `sales_by_concert` (billets vendus et taux de remplissage cumulé), `merch_attach_rate` (part des commandes avec billet qui contiennent du merch), `daily_sales` (commandes, CA, billets et merch par jour, avec jour férié et vacances scolaires) | publiée seulement si la barrière qualité passe ; aussi copiée dans `analytics.*` |

**Données personnelles (RGPD)** : l'email n'existe que dans la zone raw et dans la base source.
Dès staging, il est remplacé par un code. Le HMAC (et non un simple hash) empêche de retrouver
l'email en testant des adresses connues. La même personne garde le même code, ce qui permet les
jointures.

### 6.3 Jeu de données externe

- **Sources** : jours fériés français et vacances scolaires, publiés sur data.gouv.fr sous
  Licence Ouverte. La provenance est tracée dans `kafka/batch/data/SOURCES.json`.
- **Contenu** :
  - `public_holidays.json` : 285 jours ;
  - `school_holidays.csv` : 42 périodes, pour Paris, Lyon et Lille, de 2025 à 2027.
- **Traitement** : les vacances « Enseignants » sont exclues ; la date de fin est exclusive ;
  un « pont » d'un jour est géré.
- **Usage** : `daily_sales` est enrichie de `is_public_holiday`, `holiday_name` et
  `school_holiday_cities`, pour lire les ventes à la lumière du calendrier.

### 6.4 Qualité des données

- **Les 34 règles** (`kafka/batch/quality.py`) couvrent :
  - unicité : `customer_id_unique`, `order_id_unique`, `item_id_unique`, `payment_id_unique`,
    `product_id_unique`, `date_unique` ;
  - non-nullité : `customer_id`, `customer_code`, `event_id`, `occurred_at`, `order_id`,
    `city`, `category` ;
  - références : `customer_exists`, `order_exists`, `product_in_catalog` ;
  - domaines : `status_valid`, `item_type_valid`, et `event_type_valid` (types repris du
    contrat d'événements) ;
  - bornes : `total_not_negative`, `price_not_negative`, `amount_not_negative`,
    `quantity_positive`, `quantities_not_negative`, `created_at_not_in_future` ;
  - cohérence : `item_type_matches_catalog`, `concert_has_date_and_venue`, `dates_ordered`,
    `name_not_empty`.
- **Réconciliation** : chaque commande payée en base doit avoir son événement `order_paid`
  dans Kafka. Résultat : 192 commandes payées depuis la mise en service de Kafka, **0
  manquante**.
- **Barrière qualité** : la zone consumption n'est pas publiée si un jeu « bloquant » a plus de
  **5 %** de rejets, ou si un jeu obligatoire est vide.
  - Jeux bloquants : customers, orders, order_items, products, stock, public_holidays,
    school_holidays.
  - Jeux obligatoires : customers, orders, order_items, products.
- **Résultats** : écrits dans `analytics.quality_report` (run, jeu, règle, lignes contrôlées,
  lignes en échec, réussite, détails) et affichés dans Grafana.

### 6.5 Catalogue de données

- `analytics.data_catalog` contient une ligne par jeu : nom, zone, emplacement, format,
  propriétaire, source, description, présence de données personnelles, nombre de lignes, schéma
  (JSON) et date de mise à jour.
- Dernier relevé : 40 entrées (raw 10, dont 2 contiennent des données personnelles ; staging 9 ;
  curated 18 avec les rejets ; consumption 3).

### 6.6 Pipeline batch et orchestration (ADR-004)

**Choix** : Spark seul, sans Airflow. Airflow 3 aurait coûté 1 à 2 Go de RAM et une image de
plus, pour une chaîne linéaire lancée une fois par jour. Le choix a été fait avec l'équipe après
comparaison de 4 options.

**Exécution**

- Le conteneur `spark-batch` (même image que le streaming) fait tourner `scheduler.py` :
  - un run chaque nuit à 02:00, heure de Paris ;
  - en cas d'échec, une relance 30 min plus tard ;
  - la maintenance Delta le dimanche.
- `run.sh` pose un verrou `flock`, qui empêche deux exécutions en même temps, puis lance
  `spark-submit` sur le cluster (2 cœurs et 1 Go d'exécuteur).

**Ce qu'apporte habituellement un orchestrateur, et comment c'est couvert**

| Besoin | Réponse |
|---|---|
| Ordre des étapes | raw → staging → curated → consumption → catalog ; la première erreur arrête le run |
| Relance sans doublon | chaque étape réécrit ses sorties |
| Historique | `analytics.batch_runs` : une ligne par étape, avec statut, durée et volumes |
| Alertes | Prometheus `BatchFailed` (dernier run en échec) et `BatchStale` (aucun run réussi depuis 26 h) |

**Commandes d'exploitation** : `run.sh run`, `maintenance`, `history <jeu>`,
`timetravel <jeu> <version>` et `restore <jeu> <version>`.

**Dernier run mesuré** (`batch-20261215T141002Z`) :

| Étape | Lignes | Durée |
|---|---|---|
| raw | 1 462 | 87 s |
| staging | 2 332 | 141 s |
| curated | 1 714 retenues, 618 rejetées | 218 s |
| consumption | 15 | 104 s |
| catalog | 40 | 98 s |

Durée totale : environ **10 min 48**.

**Exactitude vérifiée** contre les bases sources :

- `daily_sales` est identique au calcul SQL direct (13/12 : 4 commandes, 244 € ; 14/12 :
  4 commandes, 247,50 € ; 15/12 : 193 commandes, 21 330 €) ;
- les billets par concert sont identiques (12, 8, 339, 112) ;
- une relance donne les mêmes lignes (idempotence).

**Time travel vérifié** : `history curated.orders` montre les versions 0 à 3. `timetravel
staging.customers 0` donne 30 lignes contre 30 aujourd'hui, avec 0 différence.

**Maintenance** : `OPTIMIZE` puis `VACUUM` avec 168 h de rétention, sur 40 tables. Durée
9 min 15, et 71 fichiers ramenés à 41.

---

## 7. Observabilité

**Prometheus** (port 9090) collecte 12 cibles :

- les 6 services Node (`/metrics`, avec prom-client) ;
- auth-service (Spring Actuator et Micrometer) ;
- NGINX (nginx-prometheus-exporter) ;
- Kafka (kafka-exporter) ;
- le driver Spark Streaming et le master Spark ;
- Prometheus lui-même.

**Métriques propres au projet** :

- latence HTTP en histogramme ;
- état des circuit breakers ;
- `outbox_pending_events` ;
- `market_stream_kafka_lag`, `market_stream_input_rows_per_second` et
  `market_stream_batch_duration_seconds`, par requête Spark ;
- `market_batch_last_run_failed` et `market_batch_last_success_timestamp_seconds` ;
- `notification_emails_total`.

**9 règles d'alerte** :

| Alerte | Condition |
|---|---|
| `ServiceDown` | cible injoignable pendant 30 s |
| `HighErrorRate` | plus de 5 % de réponses 5xx |
| `HighLatencyP95` | latence p95 supérieure à 1 s |
| `CircuitBreakerOpen` | un circuit breaker ouvert |
| `KafkaBrokerDown` | le broker Kafka est injoignable |
| `OutboxBacklog` | plus de 100 événements en attente |
| `StreamingLagHigh` | plus de 1 000 messages de lag pendant 2 min |
| `BatchFailed` | le dernier run du batch est en échec |
| `BatchStale` | aucun run réussi depuis plus de 26 h |

Les règles ont des **tests unitaires `promtool`**, exécutés en CI. Mesure réelle : arrêter
payment-service déclenche `ServiceDown` en environ 35 s, et l'alerte s'éteint au redémarrage.

**Grafana** (port 3006) : sources de données et tableaux de bord sont provisionnés depuis le
dépôt.

- « Market — Plateforme (technique) » : cibles, req/s, 5xx, latence p95 par service, NGINX,
  auth, circuit breakers, messages par topic, outbox, lignes lues par Spark, lag, durée et état
  des micro-batchs, mémoire Node.
- « Market — Ventes temps réel (Spark) » : CA, commandes payées, refus, panier moyen, CA et
  commandes par minute, billets et merch, alertes métier, et une ligne « Batch lakehouse »
  (dernières exécutions, dernier contrôle qualité, catalogue de données).

**Jaeger** (port 16686, OpenTelemetry) :

- les services Node envoient leurs traces en OTLP ;
- une commande donne une trace à travers orders, catalog, inventory et payment, avec les
  requêtes SQL ;
- chaque ligne de log porte `trace=<id>`, ce qui relie les logs aux traces.

---

## 8. Sécurité

- **Secrets** : uniquement dans `.env`, ignoré par git et généré par `init-env.js` (aléatoire,
  différent sur chaque PC). `.env.example` ne contient que `change-me`.
- **Moindre privilège partout** :
  - un rôle PostgreSQL par service ;
  - `analytics_reader` pour Grafana et le dashboard ;
  - `lakehouse_reader` en lecture seule, sur des tables précises (vérifié : refusé sur
    `outbox`, et refusé en écriture sur MongoDB) ;
  - comptes MinIO limités chacun à leur bucket ;
  - port de statut NGINX (8081) non exposé.
- **Authentification et autorisation** : JWT court, rôles vérifiés à la passerelle et dans le
  service, refus tracés dans les logs, limitation de débit sur le login.
- **Données personnelles** : pseudonymisation HMAC dès staging, et emails de test envoyés à une
  boîte locale (Mailpit). Aucun email réel ne part.
- **Limites** : TLS n'est pas activé (environnement local) ; le simulateur garde des
  identifiants admin, c'est un outil de démo local uniquement.

---

## 9. Difficultés rencontrées et arbitrages

| # | Difficulté | Analyse | Arbitrage ou solution |
|---|---|---|---|
| 1 | Airflow était prévu pour le batch | 1 à 2 Go de RAM en plus sur une machine déjà chargée, pour une chaîne linéaire | Spark seul avec un planificateur maison ; les fonctions d'un orchestrateur sont couvertes une à une (ADR-004). Plan B : Airflow lancera `run.sh` tel quel |
| 2 | Plateforme très lente : un `select 1` en Spark prenait 20 s, une commande courte 2 min | CPU de la VM WSL saturé par les healthchecks : une JVM Kafka toutes les 10 s, mongosh toutes les 5 s, environ 2 CPU occupés en continu | Healthchecks espacés à 30 s, avec démarrage rapide (`start_interval`) : la commande de diagnostic passe de **121 s à 36 s** |
| 3 | Maintenance Delta interrompue après plus de 17 min | `VACUUM` listait les fichiers avec 10 000 tâches Spark (paramètre par défaut) | `parallelPartitionDiscovery.parallelism=8` : **9 min 15** |
| 4 | La barrière qualité bloquait le batch : 618 événements sur 1 132 rejetés | Des événements de test anciens portaient des identifiants UUID, d'avant le passage à l'option a (règle `order_id_not_null`) | Rejets conservés et visibles dans le rapport qualité, mais seuls les jeux qui alimentent les agrégats bloquent la barrière |
| 5 | Format des identifiants d'événement | Les UUID ne se joignaient pas aux clés des bases | Option a : clés des bases écrites en texte ; contrat d'événements mis à jour |
| 6 | Pas de transaction MongoDB sans replica set | Outbox du catalogue non atomique | Risque accepté et documenté, comblé par la copie nocturne ; plan B : replica set à un nœud |
| 7 | MinIO ne publie plus d'images Docker gratuites (depuis le 23/10/2025) | Plus d'image officielle maintenue | Image Chainguard, même logiciel, épinglée par digest |
| 8 | Run batch complet d'environ 10 min pour peu de données | Beaucoup de petites écritures Delta sur MinIO, worker partagé avec le streaming | Accepté pour un batch de nuit ; piste d'amélioration : regrouper les écritures |
| 9 | Bugs d'intégration OpenTelemetry | En version 3.x de `sdk-trace`, `BatchSpanProcessor` prend un objet d'options ; les middlewares Express créaient trop de spans | Corrigé, et les spans des middlewares sont filtrés |
| 10 | Test du gauge Prometheus de dashboard-api instable | Les collectes parallèles se marchaient dessus | Une seule promesse de rafraîchissement partagée |

---

## 10. Bonus : email de confirmation d'achat

- **Service** : `services/notification-service` (Node.js, kafkajs, nodemailer), groupe de
  consommateurs `notification-service` sur `orders.events`.
- **Fonctionnement** : pour chaque `order_paid`, le service :
  1. obtient un token `service_account` ;
  2. lit la commande (`GET /v1/orders/{id}`) et l'email du client (`GET /v1/customers`) ;
  3. demande les noms des produits au catalogue (`productsByIds`) ;
  4. envoie un email texte et HTML : lignes, quantités, montants, total.
- **Mailpit** (port 8025) : une boîte mail de test locale qui affiche les emails reçus. Aucun
  email ne quitte la machine.
- **Fiabilité** :
  - l'offset Kafka n'est validé qu'après l'envoi : un échec fait retraiter l'événement ;
  - pendant l'exécution, un `event_id` déjà traité est ignoré ;
  - au premier démarrage, seules les nouvelles commandes reçoivent un email (pas tout
    l'historique) ;
  - au redémarrage, le service reprend à son dernier offset.
- **Vérifié** :
  - commande n° 277 payée : email reçu en environ 1 s, avec les bons produits et un total de
    168,00 € ;
  - commande n° 278 en échec de paiement : aucun email ;
  - après redémarrage, aucun email renvoyé.
- **Supervision et tests** : métrique `notification_emails_total{result}`, cible Prometheus,
  4 tests unitaires.

---

## 11. Qualité logicielle, tests et CI

**Tests**

| Composant | Tests |
|---|---|
| orders-service | 27 (Jest) |
| inventory-service | 25 |
| catalog-service | 16 |
| dashboard-api | 14 |
| payment-service | 11 |
| notification-service | 4 |
| Contrats Kafka | 11 (Python) |
| Simulateur | 4 |
| Logique du streaming | 16 (sans Kafka) |
| Logique du batch | 19 (sans infrastructure) |

**CI GitHub Actions**, à chaque push :

- tests des 6 services Node ;
- build Maven de l'auth-service ;
- validation des contrats d'événements ;
- `promtool check config` et `promtool test rules` ;
- validité JSON des tableaux de bord Grafana ;
- construction des images Docker.

**Limite** : la CI ne lance pas les tests Spark (streaming et batch). Ils passent en local, dans
le conteneur.

**Démarrage** : `node scripts/init-env.js` puis `docker compose up -d`. Les fins de ligne LF des
scripts shell sont imposées par `.gitattributes`, pour que les PC Windows fonctionnent aussi.

---

## 12. Limites et perspectives

| Limite actuelle | En production |
|---|---|
| 1 broker Kafka, facteur de réplication 1 | 3 brokers, réplication 3, `min.insync.replicas=2` |
| 1 serveur PostgreSQL | réplica en streaming, puis un serveur par domaine si la charge le justifie |
| MongoDB sans replica set | replica set, avec outbox transactionnelle |
| Batch sans orchestrateur | Airflow si les chaînes se multiplient |
| 1 worker Spark partagé entre streaming et batch | workers séparés, ou ressources réservées |
| Pas de TLS, secrets dans `.env` | TLS partout, gestionnaire de secrets (Vault…) |
| Tests Spark hors CI | les ajouter à la CI |
| Indicateurs Grafana non organisés par rôle | un tableau de bord par rôle, avec démonstration d'optimisation |

Pistes de bonus non réalisées : recommandations « les fans ont aussi acheté » (calcul de
co-achats par le batch et exposition en GraphQL), alerte de retour en stock.

---

## 13. Correspondance avec les attendus du sujet

| Attendu | Où c'est fait |
|---|---|
| Un moteur relationnel et un moteur NoSQL justifiés | §3.1, ADR-001, ADR-002 |
| Indexation, partitionnement, sauvegarde | §3.4 à §3.6 |
| Au moins 3 microservices avec leurs propres données | §4.1 (6 services métier, un schéma ou une base chacun) |
| Une API REST et une GraphQL, contrat d'abord, versionnées | §4.2 |
| API gateway | §4.3, ADR-005 |
| Pattern de résilience | §4.5 (Saga, circuit breaker, idempotence) |
| Socle d'observabilité | §7 |
| Au moins 3 rôles, matrice des droits, contrats déclarant la sécurité | §4.4 |
| Pipeline de streaming sur un flux métier | §5.1 et §5.2 |
| Fenêtrage et gestion d'état | §5.3 |
| Cas d'usage temps réel visible dans le tableau de bord | §5.3 et §5.5 (5 types d'alertes) |
| Tolérance aux pannes démontrée | §5.4 |
| Lakehouse en zones, avec time travel | §6.1, §6.2, §6.6 |
| Pseudonymisation | §6.2 |
| Qualité des données et catalogue | §6.4 et §6.5 |
| Jeu de données externe | §6.3 |
| Démarrage en une commande, README | §11 |
| Au moins un ADR par volet | `docs/adr/` (7 ADR) |
| Tableau rôles / temps réel | §5.6 (partiel, limites indiquées) |
