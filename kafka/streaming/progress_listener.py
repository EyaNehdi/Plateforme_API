"""Observabilité du flux : un StreamingQueryListener écrit chaque micro-batch dans analytics.stream_progress.

Spark appelle onQueryProgress à la fin de CHAQUE micro-batch de CHAQUE requête. On en tire :
  débit (lignes/s en entrée et traitées), durée du batch, watermark, lignes en état, et le LAG :
      lag = somme sur les partitions de (dernier offset RÉEL dans Kafka - endOffset du batch)
          = messages déjà dans Kafka mais pas encore traités.
Pourquoi interroger Kafka : le "latestOffset" du rapport de Spark est le dernier offset qu'il avait VU en
planifiant le batch. Les messages arrivés pendant le batch n'y sont pas, et le lag paraîtrait toujours nul.
On lit donc les vrais derniers offsets (lecture des offsets seulement : aucun message consommé, aucun
groupe de consommateurs modifié). Si Kafka ne répond pas, on se replie sur le latestOffset de Spark.
Upsert sur (query_name, batch_id) : un batch rejoué après une panne met à jour sa ligne au lieu d'en ajouter une.
Une erreur d'écriture est journalisée puis ignorée : l'observabilité ne doit jamais arrêter le traitement.
"""
from __future__ import annotations

import json
import math
from datetime import datetime

from pyspark.sql.streaming import StreamingQueryListener

import common


def _offsets(value) -> dict:
    """Offsets Kafka {topic: {partition: offset}} ; Spark les donne en objet ou en texte JSON selon le cas."""
    if value is None:
        return {}
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def kafka_lag(sources: list[dict], latest=None) -> int | None:
    """Messages restant à lire après ce batch, toutes partitions et tous topics confondus.

    latest(topic, partition) -> dernier offset réel dans Kafka. Absent : latestOffset du rapport de Spark.
    """
    lag, seen = 0, False
    for src in sources or []:
        if "Kafka" not in src.get("description", ""):
            continue
        end, spark_latest = _offsets(src.get("endOffset")), _offsets(src.get("latestOffset"))
        for topic, partitions in end.items():
            for part, done in partitions.items():
                last = latest(topic, int(part)) if latest else spark_latest.get(topic, {}).get(part)
                if last is not None:
                    lag += max(int(last) - int(done), 0)
                    seen = True
    return lag if seen else None


def _num(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else x


def _ts(text: str | None):
    return datetime.fromisoformat(text.replace("Z", "+00:00")) if text else None


def progress_to_row(p: dict, latest=None) -> dict:
    """Logique pure : JSON de StreamingQueryProgress -> ligne de analytics.stream_progress."""
    return {
        "query_name": p.get("name") or p["id"],
        "batch_id": p["batchId"],
        "run_id": p["runId"],
        "batch_ts": _ts(p["timestamp"]),
        "num_input_rows": p.get("numInputRows", 0),
        "input_rows_per_sec": _num(p.get("inputRowsPerSecond")),
        "processed_rows_per_sec": _num(p.get("processedRowsPerSecond")),
        "batch_duration_ms": (p.get("durationMs") or {}).get("triggerExecution"),
        "kafka_lag": kafka_lag(p.get("sources"), latest),
        "watermark": _ts((p.get("eventTime") or {}).get("watermark")),
        "state_rows": sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators") or []) or None,
    }


def write_progress(row: dict) -> None:
    common.upsert("stream_progress", [row], key_columns=["query_name", "batch_id"], touch_updated_at=False)


class ProgressListener(StreamingQueryListener):
    """sink : fonction qui reçoit la ligne (PostgreSQL par défaut ; une liste dans les tests)."""

    def __init__(self, sink=write_progress, probe_kafka: bool = True):
        super().__init__()
        self.sink = sink
        self.probe_kafka = probe_kafka
        self._consumer = None

    def _latest(self, topic: str, partition: int) -> int:
        """Dernier offset réel d'une partition (lecture des offsets uniquement, rien n'est consommé)."""
        from confluent_kafka import Consumer, TopicPartition   # import ici : les tests de logique s'en passent
        if self._consumer is None:
            self._consumer = Consumer({"bootstrap.servers": common.KAFKA_BROKERS, "group.id": "spark-lag-probe",
                                       "enable.auto.commit": False})
        _low, high = self._consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=5)
        return high

    def onQueryStarted(self, event):
        common.log.info("requête démarrée : %s (run %s)", event.name, event.runId)

    def onQueryProgress(self, event):
        try:
            progress = json.loads(event.progress.json)
            try:
                row = progress_to_row(progress, self._latest if self.probe_kafka else None)
            except Exception as exc:  # noqa: BLE001 - Kafka injoignable : repli sur le rapport de Spark
                common.log.warning("lag réel indisponible (%s) : repli sur le latestOffset de Spark", exc)
                row = progress_to_row(progress)
            self.sink(row)
            if row["num_input_rows"]:
                common.log.info("%s batch %s : %s lignes, %s ms, lag %s", row["query_name"], row["batch_id"],
                                row["num_input_rows"], row["batch_duration_ms"], row["kafka_lag"])
        except Exception as exc:  # noqa: BLE001 - l'observabilité ne doit pas tuer le flux
            common.log.warning("stream_progress non écrit : %s", exc)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        # (le client Kafka de mesure est fermé avec le processus)
        if event.exception:
            common.log.error("requête %s arrêtée sur erreur : %s", event.id, event.exception)
        else:
            common.log.info("requête %s arrêtée", event.id)
