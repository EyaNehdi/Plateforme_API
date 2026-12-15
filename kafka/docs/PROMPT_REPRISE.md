# Prompt de reprise — à coller dans Claude Code (VS Code) sur le nouveau poste

> **Mise à jour 2026-12-14 — intégration dans le dépôt de l'équipe.** Ce qui a changé par rapport au texte ci-dessous :
> - **Un seul `docker-compose.yml`**, à la racine du dépôt (le `kafka/docker-compose.yml` n'existe plus). Les commandes
>   `docker compose ...` se lancent depuis la racine ; les chemins montés sont `./kafka/streaming`, `./kafka/spark`, etc.
> - **Un seul `.env`**, à la racine (`node scripts/init-env.js` ajoute `ANALYTICS_*` et `MINIO_*`). `kafka/.env.example` n'existe plus.
> - **Un seul PostgreSQL** : celui de l'équipe, **postgres:18-alpine**, port 5433, admin = `POSTGRES_USER` du `.env` racine.
>   Le schéma analytics est créé par `db/init/20_analytics_roles.sh` et `db/init/21_analytics.sql` (ex-`postgres/init/`).
>   Le volume `kafka_pg-data` n'est plus utilisé.
> - Le volume Kafka garde son nom **`kafka_kafka-data`** (nom fixé dans le compose) : la restauration du § 5.4 ne change pas.
> - **Contrat (option a, décidée en équipe)** : les identifiants sont les clés serial des bases, en texte : `"42"`
>   (`order_id`, `customer_id`, `payment_id`, `product_id`, `warehouse_id`), plus de uuid ni de `EVT-0001`/`MER-0001`.
>   `event_id` reste un uuid. Billetterie : chaque catégorie de places est un produit (1 à 4), le merch a un seul sku
>   par produit (`sku` = `product_id`). `mock_producer.py` suit les données de `db/init/05_seed.sql` ; le scénario
>   onsale vise le produit 3 (340 places). Spark n'a pas changé (il lit déjà tout en texte).
> - Les journaux sauvegardés dans `backups/` contiennent encore les anciens identifiants (`EVT-...`) : Spark les compte
>   quand même (284 attendu), mais les nouveaux flux auront le nouveau format.
> - Les tests de contrat tournent en CI (job `kafka-contracts`), avec une vérification que les `.json` sont à jour.

> Ouvre le dossier `kafka` dans VS Code, lance Claude Code, et colle **tout le texte sous la ligne** ci-dessous.

---

Tu reprends un projet en cours sur un nouveau poste (Windows + Docker Desktop). Je suis P3 dans un projet
EFREI à 3 personnes, « Market » (billetterie de concerts + merchandising). Mon périmètre : Kafka, Spark
Structured Streaming, lakehouse MinIO/Delta, Airflow, API du dashboard. Mes deux collègues (P1, P2) font les
microservices métier (dont un service Auth en Spring Boot + JWT) et le front. Je suis noté **individuellement
à l'oral** : je dois pouvoir expliquer chaque ligne. **Parle-moi en français.**

Ta mission dans cette session, **dans cet ordre, sans rien modifier ni lancer avant mon accord** :
1. Analyser tout le dossier (et les dépôts front/back de ma collègue si je t'indique où ils sont).
2. Me faire un état des lieux court : ce qui existe, ce qui marche, les écarts avec ce que je décris ici.
3. Proposer un **plan d'intégration** (Kafka + Spark + lakehouse ↔ back ↔ front) découpé en briques testables.
4. Remettre la stack en route sur ce poste (§ 5), brique par brique.
Ensuite on reprendra l'étape I puis les phases 3 et 4 (§ 7), **jamais sans moi**.

## 1. Règles de travail (obligatoires)

- **Ne lance jamais `docker compose down -v`** ni aucune commande qui supprime le volume `kafka_kafka-data`
  (jeu de référence : 500 visites, **284 `order_paid`**). Pour supprimer un autre volume (ex. `kafka_pg-data`
  pour rejouer les scripts d'init), demande-moi d'abord et ne supprime que celui-là.
- **Une brique à la fois** : démarrer, vérifier avec une commande de contrôle, me montrer le résultat, puis
  passer à la suivante. Jamais toute la stack d'un coup.
- **Avant chaque commande** (Docker, psql…), explique en une phrase ce qu'elle fait et ce qu'on attend.
- **Après chaque erreur**, explique la cause en 2-3 phrases simples avant de corriger.
- Crée chaque fichier monté **avant** le `up` du service qui le monte. Fins de ligne **LF** pour tous les `.sh` (vérifie-les).
- **Ne modifie pas le contrat d'événements** (`contracts/events/`, les schémas Spark de `streaming/common.py`,
  le format de `mock_producer.py`) sans me le signaler : il est partagé avec P1 et P2.
- **Aucun secret en dur** : tout passe par `.env` ; `.env.example` a les mêmes clés avec `change-me`.
- Correction minimale, dis ce que tu changes. Point très court à la fin de chaque étape
  (ce qui marche / ce qui a changé / prochaine étape).
- Le jury exige que **chaque chiffre vienne des vraies bases/API/Kafka** : pas de valeur codée en dur dans le front ou l'API.
- Ne touche à aucune base ou service local du poste qui n'appartient pas au projet sans me demander.

## 2. Documents à lire en premier

- `docs/P3_phase2_journal.md` : **le journal complet** (architecture, théorie, étapes A à H avec résultats,
  incidents, toutes les commandes, choix à défendre, exactly-once, limites). C'est la référence.
- `context/` : sujet (`Projet_final_Market.docx`), découpage microservices (`Market_decoupage_microservices.pptx`),
  présentation (`Market.pptx`), grille d'évaluation (`RNCP40875 - Grilles d'évaluation Bloc 1.pdf`).
- `contracts/events/` : schémas JSON du contrat (enveloppe commune + payload par topic) et `generate_schemas.py`.
- `mock_producer.py` : faux producteur qui respecte le contrat (scénarios `normal`, `onsale`, `refusals`, `abandon_late`).
- `docker-compose.yml`, `postgres/init/`, `minio/init.sh`, `spark/`, `streaming/`, `tests/`.

## 3. Ce qui est fait (phase 2 : étapes A à H, toutes validées)

**Stack Docker** (nom de projet Compose = nom du dossier `kafka`, d'où les volumes `kafka_*`) :

| Service | Image | Port hôte | Rôle |
|---|---|---|---|
| kafka | apache/kafka:3.8.1 (KRaft, `CLUSTER_ID` fixe, `KAFKA_LOG_DIRS=/var/lib/kafka/data`) | 29092 | broker ; interne `kafka:9092` ; auto-création des topics désactivée |
| kafka-init | apache/kafka:3.8.1 | — | crée 7 topics (`create-topics.sh`) |
| kafka-ui | kafbat/kafka-ui:v1.1.0 | 8085 | UI |
| kafka-exporter | danielqsj/kafka-exporter:v1.8.0 | — | métriques Prometheus |
| postgres | postgres:16-alpine | **5433** | base `market`, schéma `analytics` (5433 car l'ancien poste avait un PostgreSQL local sur 5432) |
| minio + minio-init | cgr.dev/chainguard/minio épinglée par digest | 9000 / 9001 | buckets `lakehouse` (zones raw/staging/curated/consumption), `checkpoints`, `backups` |
| spark-master / spark-worker | market/spark:3.5.3 (build `./spark`) | 8082, 7077 | cluster (worker 4 cœurs, 3 Go) |
| spark-streaming | market/spark:3.5.3 | 4040 | driver : `streaming/streaming_app.py`, `restart: on-failure` |

Topics : `clickstream`, `orders.events`, `payments.events`, `inventory.events`, `catalog.events`, `alerts`, `dlq.events`.

Versions figées : Spark 3.5.3 / Scala 2.12 / Java 17, Delta 3.2.1 (`delta-spark` installé en `--no-deps`),
hadoop-aws 3.3.4, aws-java-sdk-bundle 1.12.262, spark-sql-kafka 3.5.3, kafka-clients 3.4.1, JDBC postgresql 42.7.4
(9 JAR vérifiés par SHA-1 dans le `Dockerfile`), psycopg2-binary 2.9.10, confluent-kafka 2.6.1, pymongo 4.10.1.

**PostgreSQL** (`postgres/init/00_roles.sh`, `06_analytics.sql`) : rôles `analytics_writer` (Spark/Airflow)
et `analytics_reader` (API) ; tables `kpi_minute` (PK `window_start`), `alerts` (PK `alert_id` = md5,
UNIQUE(alert_type, entity_key, window_start), trigger `pg_notify('alerts', json)`), `stream_progress`
(PK query_name, batch_id), et pour la phase 3 : `sales_by_concert`, `merch_attach_rate`, `quality_report`, `data_catalog`.

**Application streaming** (`streaming/`) : logique pure (`build_*`) séparée des entrées/sorties (`foreachBatch`).
6 requêtes, un checkpoint chacune sur `s3a://checkpoints/streaming/<nom>`, watermark 2 min :
- `kpi_minute` : `order_paid` par fenêtre de 1 min → upsert ;
- `scalping` (2 min glissante / 30 s, > `SCALPING_MAX_ORDERS` par client), `payment_failures` (1 min, ≥ 10 paiements
  et > 20 % de refus), `inventory` (concert ≥ 90 %, stock merch bas, entrepôt saturé), `abandoned_cart`
  (fenêtre de session, `ABANDONED_CART_GAP` = 2 min pour la démo) → `analytics.alerts` (ON CONFLICT DO NOTHING)
  **puis** topic Kafka `alerts` (même enveloppe que le contrat, `event_id` = uuid5 de l'`alert_id`) ;
- `bronze_events` : copie brute de 6 topics → Delta `s3a://lakehouse/raw/events`, partitionné (topic, ingest_date) ;
- listener : une ligne par batch dans `stream_progress`, avec le **lag réel** lu dans Kafka (confluent-kafka).

**Preuves obtenues** : 34 tests de contrat + 16 tests de logique Spark OK ; historique → 284 ; scénario onsale → 412 ;
alertes sans doublon ; raw Delta = offsets Kafka par topic ; panne volontaire (`docker compose kill spark-streaming`
pendant un flux de 348 `order_paid`) → 475 + 348 = **823 exact**, 0 doublon, 289 alertes en base = 289 dans Kafka
(effectively-once = rejeu depuis le checkpoint + écritures idempotentes).

**Fichier modifié qui appartient à l'équipe** : `contracts/events/generate_schemas.py` (ajout de
`encoding="utf-8"`, contenu des schémas identique) → à signaler à P1/P2.

## 4. Ce que le zip ne contient PAS (important)

- **Les volumes Docker** (Kafka, PostgreSQL, MinIO) ne sont pas dans le dossier. Sur ce poste ils sont vides.
- **Mais** `backups/kafka-logs-2026-12-13/` contient les journaux Kafka du **jeu de référence** (500 visites,
  284 `order_paid`, même `cluster.id` que le `CLUSTER_ID` du compose). Les données des tests ultérieurs (onsale,
  panne) sont perdues : ce n'est pas grave, Spark recalcule tout depuis Kafka (`startingOffsets=earliest`)
  avec des checkpoints neufs.
- `.venv/` ne doit pas être réutilisé (chemins absolus de l'autre poste) : le recréer.
- Le dossier doit s'appeler **`kafka`** (sinon les volumes s'appelleront autrement) ; sinon, fixer
  `COMPOSE_PROJECT_NAME=kafka` dans `.env` après m'en avoir parlé.

## 5. Remise en route sur ce poste (après mon accord, une brique à la fois)

1. Vérifier : Docker Desktop lancé, mémoire vue par Docker (`docker info` → viser ≥ 8 Go ; sinon proposer
   un `%USERPROFILE%\.wslconfig` avec `memory=10GB`, `swap=4GB` puis `wsl --shutdown`), ports libres
   (29092, 8085, 5433, 9000, 9001, 8082, 7077, 4040), fins de ligne LF des `.sh` (le zip peut les avoir convertis).
2. `.env` présent (sinon le recréer depuis `.env.example` avec des secrets aléatoires).
3. Recréer le venv : `python -m venv .venv` puis `.\.venv\Scripts\python.exe -m pip install -r requirements.txt -r requirements-dev.txt`
   → `.\.venv\Scripts\python.exe -m pytest tests -v` (34 OK attendus).
4. **Restaurer Kafka avant tout `up`** : vérifier que le volume `kafka_kafka-data` n'existe pas ou est vide, le
   créer, y copier `backups/kafka-logs-2026-12-13/` avec le propriétaire de l'utilisateur de l'image
   `apache/kafka` (vérifier son uid avec `docker run --rm --entrypoint id apache/kafka:3.8.1`), puis
   `up -d kafka` → healthy → `kafka-get-offsets.sh` : orders.events = 618, payments 309, inventory 852, clickstream 1787.
5. Puis dans l'ordre : kafka-init, kafka-exporter, kafka-ui → postgres (healthy, 7 tables) → minio → minio-init
   (« Buckets prêts. ») → `docker compose build spark-master` (image ~2,4 Go) → spark-master → spark-worker
   → tests logiques Spark (16 OK, commande dans le journal) → spark-streaming (« started 6 streaming queries »).
6. Contrôle final : `SELECT sum(orders_paid) FROM analytics.kpi_minute;` = **284**. Si ce n'est pas 284, on
   analyse ensemble avant de changer quoi que ce soit.

## 6. Préparer l'intégration avec le back et le front (à analyser, puis plan à me proposer)

Regarde le code de P1/P2 (je te dirai où) et vérifie point par point :
- **Contrat Kafka** : leurs producteurs émettent-ils exactement l'enveloppe et les payloads de `contracts/events/`
  (`event_id` uuid, `occurred_at` ISO en UTC avec `Z`, montants en **centimes entiers**, clés de partition
  `order_id`/`session_id`/`sku`…, email seulement dans `order_created`) ? Proposer de réutiliser
  `tests/test_contracts.py` contre leurs vrais messages. Lister les écarts **sans corriger le contrat seul**.
- **Bootstrap Kafka** : dans Docker → `kafka:9092` ; depuis l'hôte → `localhost:29092`.
- **Un seul docker-compose pour l'équipe** (ou plusieurs fichiers `-f`) : réseau commun, noms de services,
  ports qui ne se chevauchent pas, `depends_on` avec healthchecks.
- **PostgreSQL partagé** : un schéma et un rôle **par service** (ex. `auth` + rôle `auth_service`), créés dans
  `postgres/init/00_roles.sh`, mots de passe dans `.env`. Le service Auth pointait vers
  `localhost:5432/market` avec le superutilisateur `postgres` : dans Compose, il faut
  `jdbc:postgresql://postgres:5432/market` et son rôle dédié. Le `JWT_SECRET` a circulé en clair → le régénérer,
  uniquement dans `.env`.
- **MongoDB (catalogue)** : `mock_producer.py` cite `infra/mongo/init/02_seed_catalog.js`, mais `infra/` est vide
  ici. Trouver chez mes collègues où est MongoDB, comment il est lancé, et prévoir son ingestion dans le lakehouse
  (exigence « base non relationnelle » + « sources multivariées »).
- **API du dashboard (phase 4, mon périmètre)** : lecture seule avec `analytics_reader`, endpoints sur
  `kpi_minute`, `alerts`, `stream_progress` et les tables de la phase 3, alertes en direct par SSE via
  `LISTEN alerts`. Vérifier ce que le front attend (URL, format JSON, CORS, authentification JWT ou non).
- Me dire ce que **chaque personne** doit changer, et dans quel ordre on teste l'intégration.

## 7. Ce qu'il reste à faire (dans l'ordre)

1. **Étape I — optimisation chiffrée** (compétence C2.4) : me proposer d'abord un protocole. Remise à zéro des
   checkpoints MinIO et des tables `analytics` uniquement (**jamais Kafka**), même flux `--seed 42`.
   Expériences : `spark.sql.shuffle.partitions` 200 vs 6, `SPARK_CORES_MAX` 1 vs 2 (aussi preuve de scalabilité),
   éventuellement `ALERT_TRIGGER` 30 s vs 10 s. Mesures : débit moyen, lag max, durée de batch p50,
   délai d'alerte (`created_at − window_start`), tableau avant/après.
2. **Phase 3 — Airflow + lakehouse** (avec moi) : raw → staging (nettoyage, **email pseudonymisé**) → curated
   (contrôles qualité → `quality_report`) → consumption (`sales_by_concert`, `merch_attach_rate`) ; ingestion
   MongoDB + un dataset externe ; `data_catalog` ; OPTIMIZE/VACUUM ; sauvegarde et restauration ; time travel ;
   utilisateur MinIO dédié à Spark au lieu du compte root.
3. **Phase 4 — API dashboard** (avec moi), puis intégration avec le front.

## 8. Couverture des exigences du référentiel (à garder en tête)

| Exigence | État |
|---|---|
| Base relationnelle | ✅ PostgreSQL `analytics` (contraintes, rôles, trigger) |
| Base non relationnelle (semi/non structuré) | ❌ MongoDB chez les collègues, à intégrer (phase 3) |
| Data Lake multisource et sécurisé | 🟡 raw Delta depuis 6 topics ; manque MongoDB + dataset externe, zones suivantes, pseudonymisation, utilisateur MinIO dédié |
| Traitement distribué temps réel | ✅ Kafka + cluster Spark, 6 requêtes, preuves chiffrées |
| Pipelines optimisés multidimensionnels | 🟡 streaming fait ; optimisation chiffrée (étape I) et batch Airflow à faire |
| Infra scalable et résiliente | 🟡 résilience prouvée (panne → 823 exact) ; scalabilité à démontrer (étape I, 2e worker) ; sauvegarde/restauration à faire |

Commence par l'étape 1 de ta mission (analyse), puis donne-moi l'état des lieux et le plan. N'exécute aucune
commande qui modifie quelque chose avant ma validation.
