#!/bin/bash
# Crée les topics Kafka (idempotent). Lancé par le conteneur "kafka-init".
set -euo pipefail
BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
KT=/opt/kafka/bin/kafka-topics.sh

echo "Attente de Kafka sur $BOOTSTRAP..."
# chaque appel de kafka-topics.sh démarre une JVM (plusieurs secondes) : on garde la liste
# lue ici et on ne crée que les topics manquants (au redémarrage : un seul appel en tout)
until EXISTING=$($KT --bootstrap-server "$BOOTSTRAP" --list 2>/dev/null); do sleep 2; done

# topic:partitions:rétention(ms)   7 j = 604800000   30 j = 2592000000
TOPICS=(
  "clickstream:3:604800000"
  "orders.events:3:2592000000"
  "payments.events:3:2592000000"
  "inventory.events:3:2592000000"
  "catalog.events:1:2592000000"
  "alerts:1:604800000"
  "dlq.events:1:2592000000"
)

for t in "${TOPICS[@]}"; do
  IFS=: read -r name parts retention <<<"$t"
  if [[ $'\n'"$EXISTING"$'\n' == *$'\n'"$name"$'\n'* ]]; then
    echo "$name : existe déjà"
    continue
  fi
  $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic "$name" --partitions "$parts" --replication-factor 1 \
      --config retention.ms="$retention" --config min.insync.replicas=1
done
echo "Topics prêts."
