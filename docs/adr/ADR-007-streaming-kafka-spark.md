# ADR-007 : Kafka et Spark Structured Streaming pour le temps réel

- Statut : accepté (2026-12-15)
- Volet : Streaming

## Contexte

Le tableau de bord doit afficher des KPI à la minute et lever des alertes (paiements en échec,
achats en rafale, stock qui fond, paniers abandonnés) quelques secondes après les faits. Les
événements peuvent arriver en retard ou en double, et le traitement doit reprendre sans perte
après une panne.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| **Kafka 3.8 (KRaft) + Spark Structured Streaming 3.5** | même moteur que le batch, fenêtres et watermark intégrés, checkpoints | micro-batchs (latence de quelques secondes), JVM gourmande |
| Kafka + Apache Flink | vrai flux continu, latence plus basse | un second moteur à faire tourner et à maîtriser |
| Kafka Streams | une simple bibliothèque Java | nos services sont en Node.js, et il n'existe pas de version Python |
| RabbitMQ | simple | pas de relecture de l'historique, pas de partitions |

## Décision

Kafka en mode KRaft (sans ZooKeeper), avec 7 topics. Les topics d'événements ont 3 partitions
et 30 jours de rétention, `clickstream` 7 jours, et `dlq.events` reçoit les messages illisibles.
Spark Structured Streaming lit ces topics :

- watermark de 2 min, au-delà duquel un événement trop en retard est ignoré ;
- fenêtres fixes d'1 min pour `kpi_minute` et les paiements en échec, fenêtres glissantes de
  2 min (pas de 30 s) pour les rafales d'achat et le stock, fenêtres de session pour les paniers
  abandonnés ;
- checkpoints (offsets, commits, état) dans MinIO ;
- écritures idempotentes : `INSERT … ON CONFLICT` dans `analytics.*`, un `alert_id` qui dépend
  du type, de la clé et du début de fenêtre, et une zone raw Delta dédoublonnée sur `event_id`.

Ensemble, ces choix donnent un résultat « effectivement exactement une fois » : Spark peut
rejouer un micro-batch, mais le rejouer produit le même état. Côté CAP/BASE : les vues
temps réel sont cohérentes à terme (BASE), avec un retard d'environ 10 à 30 s.

## Conséquences

- Positives : panne volontaire testée (arrêt pendant l'envoi de 823 événements) : 823 = 475 +
  348 après reprise, 0 doublon, 289 alertes en base comme dans Kafka, lag revenu de 554 à 0
  (`kafka/docs/P3_phase2_journal.md`).
- Négatives : un seul broker (facteur de réplication 1), et un worker Spark partagé avec le batch.
- Risques : perte du broker. Plan B : le volume `kafka_kafka-data` n'est jamais supprimé.
  En production, il faudrait 3 brokers, une réplication de 3 et `min.insync.replicas=2`. Un
  lag qui grandit déclenche l'alerte `StreamingLagHigh`.
