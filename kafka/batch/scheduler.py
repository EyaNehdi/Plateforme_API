"""Planificateur du batch (remplace un orchestrateur, voir l'ADR batch).

Chaque jour à BATCH_TIME (heure de Paris) : `run.sh run`. Le dimanche, ensuite : `run.sh maintenance`.
Un échec est journalisé (analytics.batch_runs + logs) et retenté une fois après BATCH_RETRY_MINUTES.
Pour lancer à la main : docker compose exec spark-batch bash run.sh run
"""
from __future__ import annotations

import logging
import os
import subprocess
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Europe/Paris")
BATCH_TIME = os.getenv("BATCH_TIME", "02:00")
RETRY_MINUTES = int(os.getenv("BATCH_RETRY_MINUTES", "30"))
RUN_SH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.sh")

log = logging.getLogger("scheduler")


def next_run(now: datetime, at: str = BATCH_TIME) -> datetime:
    hour, minute = (int(x) for x in at.split(":"))
    candidate = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    return candidate if candidate > now else candidate + timedelta(days=1)


def launch(*args: str) -> int:
    log.info("lancement : run.sh %s", " ".join(args))
    code = subprocess.call(["bash", RUN_SH, *args])
    log.info("run.sh %s terminé, code %s", " ".join(args), code)
    return code


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    while True:
        target = next_run(datetime.now(TZ))
        log.info("prochaine exécution : %s", target.isoformat())
        time.sleep(max(0.0, (target - datetime.now(TZ)).total_seconds()))
        code = launch("run")
        if code not in (0, 75):          # 75 = une exécution lancée à la main tourne déjà
            time.sleep(RETRY_MINUTES * 60)
            code = launch("run")
        if code == 0 and target.weekday() == 6:
            launch("maintenance")


if __name__ == "__main__":
    main()
