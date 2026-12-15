#!/bin/bash
# Lance le batch sur le cluster Spark. Usage : bash run.sh run | maintenance | history <jeu> | ...
# (voir batch_app.py). Le verrou empêche deux exécutions en même temps (planificateur + lancement à la main).
# parallelPartitionDiscovery.parallelism : VACUUM liste les fichiers d'une table avec ce nombre de tâches,
# 10000 par défaut (fait pour des milliers de cœurs). Sur nos 2 cœurs, la maintenance passait de
# plus de 17 min (interrompue) à 9 min avec 8 (40 tables, mesuré le 2026-12-15).
set -euo pipefail
cd "$(dirname "$0")"

exec flock --nonblock --conflict-exit-code 75 /tmp/market-batch.lock \
  /opt/spark/bin/spark-submit \
    --master "${SPARK_MASTER:-spark://spark-master:7077}" \
    --conf spark.driver.host=spark-batch \
    --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.ui.port=4041 \
    --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-1g}" \
    --conf spark.sql.sources.parallelPartitionDiscovery.parallelism=8 \
    --py-files lake.py,staging.py,quality.py,consumption.py,catalog.py \
    batch_app.py "$@"
