# ADR-004 : batch du lakehouse en Spark seul, sans orchestrateur

- Statut : accepté (2026-12-15)
- Volet : Data Lake & Lakehouse (pipeline batch)

## Contexte

Le sujet demande un pipeline d'ingestion batch qui alimente les 4 zones du lakehouse
(raw, staging, curated, consumption), avec l'email client remplacé par un code dès staging,
un rapport de qualité et un catalogue de données. Il ne demande pas d'orchestrateur.

Le plan de départ prévoyait Apache Airflow. Contraintes :

- une seule machine de développement, 7,6 Go de RAM pour Docker, dont environ 4,8 Go déjà pris par
  les services, Kafka, Spark (streaming) et l'observabilité ;
- Airflow 3 en un conteneur (`airflow standalone`) demande environ 1 à 1,2 Go, plus le driver Spark
  pendant un job, et une image avec Java et PySpark pour lancer des jobs sur le cluster ;
- le batch se résume à une chaîne linéaire d'étapes, une fois par jour.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| Airflow + `SparkSubmitOperator` | standard du marché, interface, relances, historique | 1 à 2 Go de RAM en plus, une image de plus à construire et maintenir, un point de panne de plus le jour de la soutenance |
| Airflow + `DockerOperator` | image Airflow légère | il faut monter le socket Docker, ce qui donne les droits root sur la machine |
| **Spark seul + petit planificateur** | aucune brique en plus, même image et même style de code que le streaming, peu de RAM | pas d'interface d'orchestration : relances et historique à faire nous-mêmes |
| pandas / DuckDB sans Spark | très léger | ce n'est plus du traitement distribué |

## Décision

Spark seul. Une application (`kafka/batch/batch_app.py`) enchaîne les étapes
raw → staging → curated → consumption → catalog sur le cluster Spark existant. Le conteneur
`spark-batch` (même image que le streaming) la lance chaque nuit à 02:00, heure de Paris
(`scheduler.py`), et lance la maintenance Delta le dimanche.

Ce que fait habituellement un orchestrateur est couvert ainsi :

| Besoin | Réponse |
|---|---|
| ordre des étapes | ordre du code ; la première erreur arrête l'exécution |
| relance | chaque étape réécrit ses sorties en entier (ou sa partition du jour en raw) : relancer ne crée pas de doublon. Le planificateur retente une fois après 30 min |
| exécutions concurrentes | verrou `flock` dans `run.sh` (planificateur et lancement à la main) |
| historique, durée, volumes | `analytics.batch_runs`, une ligne par étape, affichée dans Grafana |
| alerte | Prometheus `BatchFailed` (dernière exécution en échec) et `BatchStale` (pas d'exécution complète depuis 26 h) |
| barrière qualité | si un jeu qui alimente les agrégats a plus de 5 % de lignes rejetées, ou si un jeu obligatoire est vide, la zone consumption n'est pas publiée |

Côté CAP/BASE : le lakehouse est une copie de lecture, cohérente à terme (BASE). Il a jusqu'à
24 h de retard sur les bases transactionnelles, qui restent la source de vérité. Une table
Delta, elle, passe d'une version à l'autre de façon atomique : un lecteur ne voit jamais une
écriture à moitié faite.

## Conséquences

- Positives : environ 1 à 2 Go de RAM économisés, aucune image en plus, un seul langage et un seul
  style de code pour le streaming et le batch, logique testée sans infrastructure (19 tests).
- Négatives : pas d'interface pour relancer une seule étape ni de graphe de dépendances. Si le batch
  grossit (plusieurs chaînes indépendantes, dépendances entre équipes, reprises partielles),
  Airflow redevient le bon choix : les étapes sont déjà des fonctions séparées et
  `run.sh` se lance tel quel depuis un `BashOperator` ou un `SparkSubmitOperator`.
- Risque : un échec de nuit non vu. Il déclenche l'alerte `BatchFailed`. Plan B : relance à la
  main avec `docker compose exec spark-batch bash run.sh run`, ou restauration d'une table
  avec la commande `restore`.

## Mesures (2026-12-15, 1 worker, 2 cœurs et 1 Go pour le batch)

- Une exécution complète sur les données de dev (1 462 lignes de sources, 2 332 lignes staging,
  618 rejets) : 7 min pour la première, 14 min pour la relance identique (le streaming tournait en
  même temps sur le même worker et le même MinIO). Le coût vient surtout
  du nombre de petites écritures Delta sur MinIO, pas du volume : piste d'optimisation.
- Cause principale de la lenteur sur le PC : la saturation CPU de la VM Docker. Les healthchecks de
  Kafka (une JVM toutes les 10 s) et de MongoDB (mongosh toutes les 5 s) occupaient environ 2 CPU en
  continu. Passés à 30 s : une commande courte (`history`, `count`) passe de 121 s à 36 s. Un run
  complet reste à environ 10 min (beaucoup de petites écritures Delta sur MinIO) : acceptable pour
  un batch de nuit, et piste d'optimisation suivante (regrouper les écritures, moins de relectures).
- Maintenance (OPTIMIZE + VACUUM, 40 tables) : interrompue après plus de 17 min avec la
  configuration par défaut, car VACUUM liste les fichiers avec 10 000 tâches
  (`spark.sql.sources.parallelPartitionDiscovery.parallelism`). Avec 8 : 9 min 15, et 71 fichiers
  ramenés à 41.
- Chiffres vérifiés contre les bases sources : commandes et CA par jour, billets par concert
  identiques au calcul SQL direct ; 192 commandes payées depuis la mise en service de Kafka,
  0 sans événement `order_paid`.
