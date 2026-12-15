# Dossier technique : plan (15 à 25 pages)

Ce plan sert de trame au dossier à rendre. Pour chaque partie : ce qu'il faut dire, et où
trouver les preuves dans le dépôt. Tous les chiffres viennent des bases, des API ou de Kafka :
il faut les recopier depuis ces sources, jamais les inventer.

## 1. Contexte et objectifs (1 à 2 p.)

- Market : vente de billets de concert et de merchandising.
- Besoins : commandes fiables (pas de survente), catalogue souple, KPI en temps réel, analyses
  historiques, données personnelles protégées.
- Contraintes : une seule machine (7,6 Go de RAM pour Docker), tout en conteneurs, aucun secret
  dans le dépôt.

## 2. Architecture cible (3 à 4 p.)

- Vue en couches, flux d'une commande, 4 zones du lakehouse : `docs/architecture.md`.
- Démarrage : un seul `docker-compose.yml`, et un `.env` généré par `scripts/init-env.js`.

## 3. Volet 1 : bases de données (3 p.)

- PostgreSQL : un schéma et un rôle par service (ADR-001). MongoDB pour le catalogue (ADR-002).
- Modèle de données : `docs/architecture.md` §4, et `db/init/*.sql`.
- Performance : `docs/perf/explain_order_items.txt` (87 ms → 0,27 ms grâce à l'index).
- Partitionnement : `analytics.kpi_minute` par mois, avec l'EXPLAIN qui ne lit qu'une partition.
  Migration à chaud : `db/migrations/2026-12-15_kpi_minute_partitioned.sql`.
- Sauvegarde et restauration : `ops/backup/backup.sh` (pg_dump vers MinIO, gardé 14 jours, test
  de restauration automatique).

## 4. Volet Plateforme API (2 à 3 p.)

- Passerelle NGINX, JWT, rôles, limitation de débit (ADR-005).
- Contrats d'abord : `contracts/`. Saga avec compensation, circuit breaker (opossum).
- Preuves : scénarios 401 / 403 / 503 dans `docs/demo.md`, et tests dans `services/*/test`.

## 5. Volet Streaming (3 p.)

- Outbox transactionnelle (ADR-006), Kafka et Spark Structured Streaming (ADR-007).
- Fenêtres, watermark, checkpoints, idempotence : `kafka/docs/P3_phase2_journal.md`.
- Preuve : le test de panne (823 événements, 0 perte, 0 doublon).

## 6. Volet Data Lake et batch (3 p.)

- Delta sur MinIO, 4 zones (ADR-003). Batch Spark seul (ADR-004).
- Pseudonymisation, 34 règles qualité, barrière qualité, catalogue de données.
- Jeu externe : jours fériés et vacances scolaires (data.gouv, Licence Ouverte),
  `kafka/batch/data/SOURCES.json`.
- Preuves : `analytics.daily_sales` égale au calcul SQL direct, réconciliation des commandes
  payées (0 manquante), `history` et `timetravel`.

## 7. Observabilité (1 à 2 p.)

- Prometheus (9 alertes testées avec `promtool`), Grafana (2 tableaux de bord), Jaeger (une trace
  traverse 4 services), et l'identifiant de trace dans chaque ligne de log.
- Preuve : arrêter un service déclenche `ServiceDown` en environ 35 s.

## 8. Sécurité et RGPD (1 p.)

- Secrets uniquement dans `.env` (ignoré par git), et `change-me` dans `.env.example`.
- Comptes au moindre privilège : `lakehouse_reader` (lecture seule), `spark_lakehouse` et
  `backup_writer` (un bucket chacun), `analytics_reader` pour Grafana.
- Email pseudonymisé par HMAC dès la zone staging.

## 9. Difficultés rencontrées et arbitrages (2 à 3 p.)

| Difficulté | Arbitrage |
|---|---|
| Airflow prévu au départ, mais 1 à 2 Go de RAM en plus | batch en Spark seul, avec un planificateur maison (ADR-004) |
| PC très lent : `select 1` en Spark prenait 20 s | cause : les healthchecks Kafka et Mongo saturaient le CPU de la VM ; passés à 30 s, une commande courte passe de 121 s à 36 s |
| Maintenance Delta interrompue après plus de 17 min | VACUUM listait les fichiers avec 10 000 tâches ; avec 8 tâches : 9 min 15 |
| 618 anciens événements de test avec des identifiants UUID (ancien format) | rejetés et visibles dans le rapport qualité ; seuls les jeux qui alimentent les agrégats bloquent la barrière |
| Format des identifiants d'événement changé en cours de projet (option a : clés de la base en texte) | contrat d'événements mis à jour et validé avec l'équipe |
| Pas de transaction MongoDB sans replica set | outbox écrite juste après le produit, trou couvert par la copie nocturne (ADR-002) |
| MinIO ne publie plus d'images Docker gratuites depuis le 23/10/2025 | image Chainguard épinglée par digest |
| Un batch complet dure environ 10 min sur le PC | acceptable la nuit ; piste : regrouper les petites écritures Delta |

## 10. Limites et suite (1 p.)

- Un seul broker Kafka, un seul serveur PostgreSQL : 3 brokers et un réplica en production.
- La CI ne lance pas encore les tests Spark (streaming et batch).
- Ce qu'il faudrait ajouter ensuite : Airflow si le batch grossit, MongoDB en replica set.

## Annexes

- ADR : `docs/adr/`. Guide de démonstration : `docs/demo.md`. Guide d'utilisation : `README.md`.
