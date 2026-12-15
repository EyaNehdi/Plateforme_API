# ADR-006 : outbox transactionnelle pour publier dans Kafka

- Statut : accepté (2026-12-15)
- Volet : Streaming (production des événements)

## Contexte

Chaque changement d'état (commande payée, stock réservé, paiement refusé…) doit partir dans
Kafka. Si le service écrit en base puis publie dans Kafka, un crash entre les deux laisse une
base et un flux qui ne disent pas la même chose.

## Options étudiées

| Option | Pour | Contre |
|---|---|---|
| Publier directement après le `COMMIT` | simple | un événement perdu si le service tombe entre les deux |
| CDC (Debezium) | rien à coder dans les services | Kafka Connect en plus, environ 1 Go de RAM |
| **Outbox transactionnelle + relais dans le service** | événement écrit dans la même transaction que la donnée, aucune brique en plus | un relais à coder, livraison « au moins une fois » |

## Décision

Chaque service PostgreSQL écrit l'événement dans sa table `outbox`, dans la même transaction
que la donnée. Un relais kafkajs lit les lignes non publiées (`FOR UPDATE SKIP LOCKED`), les
envoie, puis les marque publiées. L'`event_id` est fixé à l'écriture dans l'outbox. Si le relais
renvoie un événement, il garde donc le même identifiant, et les consommateurs dédoublonnent sur
`event_id`.

Pour le catalogue (MongoDB sans replica set), l'outbox est une collection, écrite juste après le
produit (voir ADR-002).

Côté CAP/BASE : la base reste la source de vérité (CP). Kafka et ses consommateurs suivent avec
un léger décalage, cohérents à terme (BASE).

## Conséquences

- Positives : aucun événement perdu pour les services PostgreSQL. Les doublons possibles sont
  absorbés par `event_id`. La jauge `outbox_pending_events` et l'alerte `OutboxBacklog` (plus de
  100 en attente) montrent un relais bloqué.
- Négatives : une table de plus par service, à purger.
- Risque : Kafka indisponible longtemps fait grossir l'outbox. Plan B : rien n'est perdu, les
  événements partent au retour de Kafka. Si le volume devient important, il faudra passer au
  CDC (Debezium), sans changer le format des événements.
