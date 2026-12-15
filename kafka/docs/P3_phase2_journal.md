# P3 — Phase 2 : Kafka → Spark Structured Streaming → PostgreSQL + Lakehouse

Journal de travail au 13/12/2026 : ce qui a été construit, pourquoi, comment le vérifier.
Étapes A à H terminées et validées. Reste l'étape I (optimisation chiffrée).

---

## 1. Vue d'ensemble

```
 mock_producer.py (PC, localhost:29092)          ← remplacé plus tard par les services de P1/P2
        │  7 topics, enveloppe JSON commune (contracts/events/)
        ▼
 ┌────────────── Kafka (KRaft, 1 broker) ──────────────┐
 │ clickstream · orders.events · payments.events ·     │
 │ inventory.events · catalog.events · alerts · dlq    │
 └──────────────────────┬──────────────────────────────┘
                        │ kafka:9092 (réseau Docker)
                        ▼
 ┌──────── spark-streaming (driver) + spark-master + spark-worker ────────┐
 │ 6 requêtes, chacune avec son checkpoint s3a://checkpoints/streaming/<nom>│
 │  kpi_minute ─────────────────────────────► analytics.kpi_minute (upsert) │
 │  scalping, payment_failures, inventory, ─► analytics.alerts              │
 │  abandoned_cart                            (ON CONFLICT DO NOTHING)      │
 │                                            + topic Kafka "alerts"        │
 │  bronze_events ──────────────────────────► Delta s3a://lakehouse/raw/events│
 │  listener ───────────────────────────────► analytics.stream_progress      │
 └───────────────────────────────────────────────────────────────────────────┘
        PostgreSQL 16 (localhost:5433)              MinIO (S3, localhost:9000/9001)
```

### Les services et leurs ports (côté PC)

| Service | Image | Port PC | Rôle |
|---|---|---|---|
| kafka | apache/kafka:3.8.1 | 29092 | broker + contrôleur KRaft |
| kafka-init | apache/kafka:3.8.1 | — | crée les 7 topics puis s'arrête |
| kafka-ui | kafbat/kafka-ui:v1.1.0 | 8085 | interface web Kafka |
| kafka-exporter | danielqsj/kafka-exporter:v1.8.0 | (9308 interne) | métriques Prometheus de Kafka |
| postgres | postgres:16-alpine | **5433** | schéma `analytics` (5432 = ton PostgreSQL 18 local) |
| minio | cgr.dev/chainguard/minio@sha256:9e0f… | 9000 (S3), 9001 (console) | stockage objet du lakehouse |
| minio-init | même image | — | crée buckets et zones puis s'arrête |
| spark-master | market/spark:3.5.3 (build ./spark) | 8082, 7077 | maître du cluster |
| spark-worker | market/spark:3.5.3 | — | 4 cœurs, 3 Go |
| spark-streaming | market/spark:3.5.3 | 4040 | driver de l'application (6 requêtes) |

Volumes nommés : `kafka_kafka-data`, `kafka_pg-data`, `kafka_minio-data`.

---

## 2. Les notions à maîtriser (théorie)

**Kafka.** Un journal d'événements découpé en *topics*, eux-mêmes découpés en *partitions*. Chaque message a
un *offset* (sa position). Un consommateur avance son offset ; relire depuis un offset = rejouer. La clé de
partition (`order_id`, `session_id`…) garantit que les événements d'une même entité restent dans l'ordre.

**Spark Structured Streaming.** Le flux est traité comme une table qui grandit. Toutes les X secondes
(*trigger*), Spark lit les nouveaux offsets, exécute un *micro-batch*, écrit le résultat.

**Temps de l'événement et watermark.** On fenêtre sur `occurred_at` (quand l'événement a eu lieu), pas sur
l'heure d'arrivée. Le *watermark* (2 min) = « je n'accepte plus d'événement plus vieux que (le plus récent
vu − 2 min) ». Il permet de fermer les fenêtres et de libérer la mémoire (l'état).

**Fenêtres.**
- *Tumbling* (fixe, sans chevauchement) : 1 min → `kpi_minute`, `payment_failures`.
- *Glissante* : 2 min avançant de 30 s → chaque instant est dans plusieurs fenêtres → `scalping`, `inventory`.
- *Session* : se ferme après une inactivité (`ABANDONED_CART_GAP` = 2 min) → `abandoned_cart`.

**Modes de sortie.**
- *update* : à chaque batch, Spark renvoie les fenêtres qui ont changé, avec leur total à jour.
- *append* : une ligne n'est émise qu'une fois, quand elle est définitive (fenêtre fermée par le watermark).

**Checkpoint.** Dossier (ici sur MinIO) où chaque requête écrit `offsets/N` (plage qu'elle va lire),
`commits/N` (batch terminé) et l'état de ses fenêtres. C'est ce qui permet de reprendre après une panne.

**Exactly-once / effectively-once.** Rejeu du batch inachevé (pas de perte) + écritures idempotentes
(pas de doublon) = chaque événement compte une fois dans le résultat. Voir § 7.

**Lakehouse / Delta Lake.** Fichiers Parquet sur un stockage objet (S3/MinIO) + un journal de transactions
(`_delta_log`) : écritures atomiques, historique des versions (`DESCRIBE HISTORY`), retour en arrière (time travel).
4 zones : raw (brut) → staging (nettoyé, email pseudonymisé) → curated (contrôlé) → consumption (agrégats).

**S3 / MinIO.** Stockage objet : des *buckets* contenant des objets repérés par une clé
(`raw/events/topic=orders.events/…parquet`). Spark y accède par le connecteur `s3a://` (hadoop-aws).

---

## 3. Ce qui a été fait, étape par étape

### Étape A — secrets et contrat
- `.env` (mots de passe aléatoires de 24 caractères, jamais commités), `.env.example` (mêmes clés, `change-me`),
  `.gitignore` (`.env`, `.venv/`, `backups/`…).
- `kafka-exporter` démarré (il n'avait jamais tourné).
- `tests/test_contracts.py` : 34 tests qui rejouent `mock_producer.py` sur 4 scénarios et vérifient l'enveloppe,
  le payload par topic, les montants entiers, les clés de partition, l'email seulement dans `order_created`,
  l'absence de survente et la compensation de la Saga.
- **Correctif** : `generate_schemas.py` écrivait en cp1252 sous Windows (JSON invalide). Ajout de
  `encoding="utf-8"`, schémas régénérés, contenu prouvé identique. **À signaler à P1/P2.**

### Étape B — PostgreSQL
- `postgres/init/00_roles.sh` : rôles `analytics_writer` (Spark, Airflow) et `analytics_reader` (API),
  schéma `analytics` possédé par l'admin. Mots de passe passés par `psql -v` (pas d'injection).
- `postgres/init/06_analytics.sql` : 7 tables, chacune avec une clé qui rend l'écriture idempotente.

| Table | Clé | Écrite par |
|---|---|---|
| kpi_minute | window_start | Spark |
| alerts | alert_id + UNIQUE(alert_type, entity_key, window_start) ; trigger `pg_notify('alerts')` | Spark |
| stream_progress | (query_name, batch_id) | listener Spark |
| sales_by_concert, merch_attach_rate, quality_report, data_catalog | (date, produit)… | Airflow (phase 3) |

- Testé d'abord dans un conteneur jetable (les scripts d'init ne tournent qu'une fois).
- Port **5433** car ton PostgreSQL 18 local occupe le 5432.

### Étape C — MinIO
- MinIO ne publie plus d'image gratuite depuis octobre 2025 → image **Chainguard**, épinglée par digest.
  Elle contient `bash` et `mc` : healthcheck `mc ready local`, init par `minio/init.sh`.
- Buckets `lakehouse` (zones raw/staging/curated/consumption), `checkpoints`, `backups`.

### Étape D — image et cluster Spark
- `spark/Dockerfile` : base `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` + 9 JAR vérifiés par SHA-1
  (spark-sql-kafka 3.5.3, kafka-clients 3.4.1, commons-pool2, delta 3.2.1, hadoop-aws 3.3.4,
  aws-java-sdk-bundle 1.12.262, postgresql 42.7.4). `delta-spark` installé en `--no-deps` (un seul PySpark).
  Python : psycopg2-binary, pymongo, confluent-kafka.
- `spark/spark-defaults.conf` : Delta, S3A vers `http://minio:9000` (path-style), identifiants lus dans
  l'environnement (`AWS_*` ← `.env`), `shuffle.partitions=6`, fuseau UTC, métriques Prometheus.
- Une seule image pour master, worker, driver (et Airflow plus tard).

### Étape E — la logique (code) et ses tests
Principe : **lecture** (`read_topic`, `parse_events`) / **logique pure** (`build_*`) / **écriture** (`foreachBatch`).
Les tests appellent les mêmes fonctions `build_*` sans Kafka ni PostgreSQL.

| Fichier | Contenu |
|---|---|
| `streaming/common.py` | config (env), schémas Spark du contrat, lecture Kafka, `alert_id = md5(type|clé|début)`, upsert, `insert_alerts`, `start_query` |
| `streaming/kpis.py` | `order_paid` → fenêtre 1 min, dédoublonnage `event_id`, upsert |
| `streaming/alerts.py` | 4 détections (scalping, pic de refus, stock, panier abandonné) |
| `streaming/tests/test_logic.py` | 16 tests, dont de vrais flux (source fichier + checkpoint + redémarrages) |

### Étape F — l'application
| Fichier | Contenu |
|---|---|
| `streaming/bronze_ingest.py` | copie brute de 6 topics → Delta, `partitionBy(topic, ingest_date)`, sink Delta natif |
| `streaming/progress_listener.py` | une ligne par batch dans `stream_progress` (débit, durée, watermark, état, **lag réel**) |
| `streaming/streaming_app.py` | démarre les 6 requêtes ; si une tombe → sortie en erreur → `restart: on-failure` |

### Étape G — validation fonctionnelle (résultats réels)
| Contrôle | Résultat |
|---|---|
| `sum(orders_paid)` sur l'historique | **284** (référence) |
| après `--scenario onsale --duration 120` | **412** = 284 + 128 |
| alertes | CONCERT_NEARLY_SOLD_OUT ×2 (EVT-0003, critical), SCALPING ×8, ABANDONED_CART ×191 |
| doublons d'alertes | **0** |
| zone raw vs Kafka | égalité exacte sur les 5 topics, 0 `event_id` en double, 5 versions Delta |
| alertes en base vs topic `alerts` | 201 = 201, les 201 messages conformes au contrat |

### Étape H — panne volontaire (répétée)
Total 475 → producteur 600 visites `--seed 7` (348 `order_paid`) → `kill` à 150 visites → 30 s → `up`.
Résultat : **823 = 475 + 348**, 0 doublon, 289 alertes en base = 289 dans Kafka, lag 554 → 0.
Preuve du rejeu : `scalping/offsets/21` écrit à 22:28:50, kill à 22:28:55, `commits/21` à 22:30:39.
Reprise : 12 s (1re requête) à 51 s (les 6) après le `up`.

---

## 4. Les incidents rencontrés (et ce qu'il faut savoir en dire)

| Problème | Cause | Correction |
|---|---|---|
| `UnicodeDecodeError` sur `envelope.schema.json` | Python écrit en cp1252 sous Windows sans `encoding=` | `encoding="utf-8"` dans `generate_schemas.py` |
| **Le volume `kafka-data` était vide** | l'image `apache/kafka` écrit dans `/tmp/kafka-logs` si `KAFKA_LOG_DIRS` n'est pas défini → données dans le conteneur, perdues s'il est recréé | sauvegarde (`backups/kafka-logs-2026-12-13/`), copie dans le volume, `KAFKA_LOG_DIRS=/var/lib/kafka/data`, test `--force-recreate` |
| Docker n'avait que 7,6 Go | WSL2 prend 50 % de la RAM par défaut | `C:\Users\jr_ze\.wslconfig` : `memory=10GB`, `swap=4GB`, puis `wsl --shutdown` |
| Conteneurs arrêtés après `wsl --shutdown` | arrêt brutal pendant la fermeture de Docker | les relancer un par un |
| `minio/minio` : access denied | MinIO a cessé de publier ses images gratuites | image Chainguard épinglée par digest |
| `dropDuplicatesWithinWatermark` refusé en batch | n'existe qu'en streaming | `dropDuplicates` si `not df.isStreaming` |
| Lag toujours à 0 | le `latestOffset` du rapport Spark = dernier offset vu à la planification | le listener lit les vrais derniers offsets Kafka (confluent-kafka) |
| Seulement 5 paniers abandonnés sur l'historique | une session ne se ferme que quand le watermark avance, donc avec de nouveaux événements | comportement normal : 191 après la vente |

---

## 5. Les commandes

Toutes depuis `C:\Users\jr_ze\Desktop\efrei\use case data\kafka`, dans PowerShell.

> **Ne jamais lancer `docker compose down -v`** (efface les volumes). Même `docker compose down` sans `-v`
> recrée les conteneurs au prochain `up` : depuis le correctif `KAFKA_LOG_DIRS`, Kafka ne perd plus rien,
> mais évite-le quand même avant la soutenance.

### Démarrer (après un redémarrage du PC)
Une brique à la fois, dans cet ordre (chaque `up` attend ses dépendances) :
```powershell
docker compose up -d kafka            # attendre "healthy" : docker compose ps
docker compose up -d kafka-exporter kafka-ui
docker compose up -d postgres         # healthy
docker compose up -d minio            # healthy, puis :
docker compose up -d minio-init       # logs : "Buckets prêts."
docker compose up -d spark-master     # healthy
docker compose up -d spark-worker
docker compose up -d spark-streaming  # logs : "started 6 streaming queries"
docker compose ps -a
```
Pour le jury (« tout démarre en une commande ») : `docker compose up -d` fonctionne aussi grâce aux `depends_on`.

### Interfaces
- Kafka UI : http://localhost:8085 · MinIO : http://localhost:9001 (`minio_admin` + `MINIO_ROOT_PASSWORD` du `.env`)
- Spark master : http://localhost:8082 · Driver (onglet Structured Streaming) : http://localhost:4040
- DBeaver : `localhost:5433`, base `market`, utilisateur `market_admin` (mot de passe `POSTGRES_PASSWORD` du `.env`)

### Contrôles rapides
```powershell
# KPI total
docker compose exec postgres psql -U market_admin -d market -c "SELECT sum(orders_paid) FROM analytics.kpi_minute;"
# Alertes par type
docker compose exec postgres psql -U market_admin -d market -c "SELECT alert_type, severity, count(*) FROM analytics.alerts GROUP BY 1,2 ORDER BY 1;"
# Doublons (attendu : 0 ligne)
docker compose exec postgres psql -U market_admin -d market -c "SELECT alert_type, entity_key, window_start, count(*) FROM analytics.alerts GROUP BY 1,2,3 HAVING count(*) > 1;"
# Dernier batch et lag de chaque requête
docker compose exec postgres psql -U market_admin -d market -c "SELECT DISTINCT ON (query_name) query_name, batch_id, num_input_rows, kafka_lag, batch_duration_ms FROM analytics.stream_progress ORDER BY query_name, batch_id DESC;"
# Offsets Kafka (nombre de messages par partition)
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092
# Logs du driver
docker compose logs --tail 40 spark-streaming
```

### Produire des événements
```powershell
.\.venv\Scripts\python.exe mock_producer.py --scenario onsale --duration 120     # ouverture de billetterie
.\.venv\Scripts\python.exe mock_producer.py --scenario refusals --orders 100      # pic de refus de paiement
.\.venv\Scripts\python.exe mock_producer.py --scenario normal --orders 600 --seed 7 --rate 5   # démo de panne
```

### Tests
```powershell
# Contrat (sur le PC)
.\.venv\Scripts\python.exe -m pytest tests -v
# Logique streaming (dans le conteneur Spark, sans Kafka ni PostgreSQL)
docker compose run --rm --no-deps -v ./streaming:/opt/jobs/streaming:ro -w /opt/jobs/streaming spark-master python3 -m unittest discover -s tests -v
```

### Zone raw (Delta)
```powershell
docker compose run --rm --no-deps spark-master /opt/spark/bin/pyspark --master "local[2]"
```
```python
df = spark.read.format("delta").load("s3a://lakehouse/raw/events")
df.groupBy("topic").count().orderBy("topic").show()
spark.sql("DESCRIBE HISTORY delta.`s3a://lakehouse/raw/events`").select("version", "timestamp", "operation", "operationMetrics.numOutputRows").show(truncate=False)
exit()
```

### Démo de panne (soutenance)
```powershell
# Terminal 2 : noter le total
docker compose exec postgres psql -U market_admin -d market -c "SELECT sum(orders_paid) FROM analytics.kpi_minute;"
# Terminal 1 : le flux (affiche à la fin le nombre de order_paid : 348 avec --seed 7)
.\.venv\Scripts\python.exe mock_producer.py --scenario normal --orders 600 --seed 7 --rate 5
# Terminal 2, vers 100-150 visites :
docker compose kill spark-streaming
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders.events   # ça monte
# Terminal 2, 30 s plus tard :
docker compose up -d spark-streaming
# Quand le producteur a fini (+ ~1 min) : total = ancien + 348, 0 doublon, run_id change / batch_id continue
docker compose exec postgres psql -U market_admin -d market -c "SELECT sum(orders_paid) FROM analytics.kpi_minute;"
docker compose exec postgres psql -U market_admin -d market -c "SELECT batch_id, left(run_id::text,8) AS run, to_char(batch_ts,'HH24:MI:SS') AS heure, num_input_rows, kafka_lag FROM analytics.stream_progress WHERE query_name='kpi_minute' ORDER BY batch_id DESC LIMIT 5;"
```

---

## 6. Les choix à défendre (une phrase chacun)

- **Un faux producteur au contrat commun** : je développe sans attendre P1/P2 ; le jour de l'intégration,
  on l'arrête et rien ne change, car les tests du contrat valent pour les vrais services.
- **Logique pure séparée des entrées/sorties** : les mêmes fonctions tournent sur le flux et dans les tests.
- **`foreachBatch` + psycopg2** pour PostgreSQL : le JDBC de Spark ne sait pas faire d'upsert (`ON CONFLICT`).
- **Un checkpoint par requête** : modifier une requête n'invalide que son propre checkpoint.
- **Watermark de 2 min** : compromis entre événements en retard acceptés et mémoire occupée.
- **`ABANDONED_CART_GAP` = 2 min** (15-30 min en production) : sinon la démo dure une demi-heure.
- **Fenêtres glissantes** : « Chaque instant appartient à deux fenêtres ; un concert qui dépasse 90 % donne
  donc deux alertes, une par fenêtre. Ce n'est pas un doublon (deux débuts de fenêtre, deux identifiants),
  c'est le prix d'une détection deux fois plus réactive. »
- **Image MinIO Chainguard épinglée par digest** : même logiciel, même API S3, version figée pour la démo.
- **JAR dans l'image** (pas `--packages`) : démarrage rapide et démo possible sans réseau.
- **Lag mesuré par nous** : Spark garde ses offsets dans son checkpoint et ne les déclare pas à Kafka ;
  Kafka UI et kafka-exporter ne peuvent donc pas voir son retard.

---

## 7. L'exactly-once, à redire au jury

> Chaque micro-batch suit le même ordre. **Un :** Spark écrit dans le checkpoint (sur MinIO) la plage
> d'offsets Kafka qu'il va lire, *avant* de la traiter (`offsets/N`). **Deux :** il traite et écrit les
> résultats. **Trois :** il écrit `commits/N`. Si le programme meurt entre un et trois, au redémarrage Spark
> trouve un `offsets/N` sans `commits/N` et **rejoue exactement la même plage** : aucune perte.
>
> Un rejeu peut écrire deux fois les mêmes résultats, donc chaque écriture est **idempotente** :
> upsert sur `window_start` pour les KPI (on remplace), `alert_id` calculé + `ON CONFLICT DO NOTHING` pour
> les alertes, journal Delta qui ignore un batch déjà écrit pour la zone raw.
> **Rejeu + écritures idempotentes = effectively-once.**
>
> Nuance : le topic `alerts` est *at-least-once* (si la panne tombe entre la publication et la validation en
> base, l'alerte est republiée avec le même `event_id`, donc reconnaissable). On préfère un doublon
> reconnaissable à une perte.

Preuve observée (étape H) : `offsets/21` écrit 5 s avant le kill, `commits/21` après la reprise, même plage.

---

## 8. Limites connues

- `World.demo()` du producteur repart de zéro à chaque exécution (EVT-0003 se « revide ») → lancer `onsale`
  en une seule exécution longue.
- `WAREHOUSE_SATURATION` ne se déclenche pas avec les données de démo (entrepôts à 42 % et 82 %).
- MinIO sur un seul disque : pas de redondance (choix de prototype).
- Premiers batchs lents (10 à 40 s) : 6 requêtes sur 2 cœurs → sujet de l'étape I.
- Reprise après panne : 12 à 51 s, au-dessus de la cible indicative de 30 s du sujet pour le paiement.
- Spark utilise le compte root de MinIO : un utilisateur dédié avec une politique limitée serait mieux.

---

## 9. La suite

1. **Étape I — optimisation chiffrée (C2.4)** : expériences avant/après sur le même flux (`--seed 42`) :
   `shuffle.partitions` 200 vs 6, `SPARK_CORES_MAX` 1 vs 2, éventuellement `ALERT_TRIGGER` 30 s vs 10 s.
   Mesures : débit moyen, lag max, durée de batch p50, délai d'alerte (`created_at − window_start`).
   Demande de remettre à zéro checkpoints et tables `analytics` (jamais Kafka) : protocole à valider d'abord.
2. **Phase 3 — Airflow + lakehouse** (raw → staging → curated → consumption, qualité, pseudonymisation,
   catalogue, OPTIMIZE/VACUUM, sauvegarde et restauration, time travel).
3. **Phase 4 — API Dashboard** (lecture seule, `analytics_reader`, SSE alimenté par `LISTEN alerts`).
4. **Intégration avec P1/P2** : service Auth sur `postgres:5432` avec son propre rôle, `JWT_SECRET` régénéré
   et dans `.env` ; prévenir P1/P2 du correctif UTF-8 des schémas.
