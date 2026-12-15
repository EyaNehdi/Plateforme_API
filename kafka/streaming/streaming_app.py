"""Point d'entrée de l'application Spark Structured Streaming (conteneur spark-streaming).

Démarre 6 requêtes, chacune avec son checkpoint s3a://checkpoints/streaming/<nom> :
    kpi_minute, scalping, payment_failures, inventory, abandoned_cart, bronze_events
Si une requête s'arrête sur erreur, le programme sort en erreur : Docker le relance (restart: on-failure)
et chaque requête reprend là où son checkpoint s'était arrêté.
"""
from __future__ import annotations

import logging
import sys

import alerts
import bronze_ingest
import common
import kpis
from progress_listener import ProgressListener


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    spark = common.get_spark("market-streaming")
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressListener())        # AVANT les requêtes : aucun batch n'échappe au suivi

    queries = [kpis.start(spark), *alerts.start(spark), bronze_ingest.start(spark)]
    common.log.info("started %d streaming queries : %s", len(queries), ", ".join(q.name for q in queries))

    try:
        spark.streams.awaitAnyTermination()               # bloque tant que tout va bien
    finally:
        failed = [q for q in queries if q.exception()]
        for q in failed:
            common.log.error("requête %s en échec : %s", q.name, q.exception())
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
