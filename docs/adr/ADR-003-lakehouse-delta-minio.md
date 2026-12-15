# ADR-003 : lakehouse Delta Lake sur MinIO, en 4 zones

- Statut : accepté (2026-12-15)
- Volet : Data Lake & Lakehouse

## Contexte

Le sujet demande un data lake en zones avec historique, time travel, données personnelles
protégées, qualité et catalogue, le tout sur une seule machine et sans cloud.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| **Delta Lake 3.2 sur MinIO (S3)** | ACID, time travel, `MERGE`, `OPTIMIZE`/`VACUUM`, intégré à Spark 3.5 | lié à l'écosystème Spark ; journal `_delta_log` à entretenir |
| Apache Iceberg | format ouvert, plusieurs moteurs | il faut un catalogue (REST, Hive ou JDBC) en plus, donc un service de plus |
| Parquet seul | le plus simple | ni transaction ni time travel, et une écriture interrompue laisse des fichiers à moitié écrits |

## Décision

Delta Lake dans le bucket MinIO `lakehouse`, en 4 zones :

- `raw` : copie brute des sources et des topics Kafka, partitionnée par date d'ingestion ;
- `staging` : types propres, email remplacé par un code HMAC-SHA256 (clé hors du dépôt) ;
- `curated` : règles qualité, lignes rejetées dans `curated/rejects/*` ;
- `consumption` : agrégats métier, aussi copiés dans `analytics.*` pour Grafana et l'API.

Chaque écrivain a son compte MinIO : `spark_lakehouse` n'accède qu'à `lakehouse` et
`checkpoints`, et `backup_writer` qu'à `backups`. Aucun job n'utilise le compte root.

Côté CAP/BASE : chaque écriture Delta est atomique (une nouvelle version, ou rien), mais le lac
dans son ensemble est cohérent à terme vis-à-vis des bases sources (BASE).

## Conséquences

- Positives : `history`, `timetravel` et `restore` sont disponibles sur chaque jeu, et relancer
  une étape ne crée pas de doublon. Aucune adresse email ne sort de la zone raw.
- Négatives : beaucoup de petits fichiers sur un petit volume. La maintenance hebdomadaire
  (`OPTIMIZE` + `VACUUM` 7 jours) a ramené 71 fichiers à 41.
- Risques : perte du volume MinIO. Plan B : le lac se reconstruit à partir des sources
  (PostgreSQL, MongoDB, et Kafka gardé 30 jours) en relançant le batch. Les bases ont leur
  propre sauvegarde (ADR-001).
