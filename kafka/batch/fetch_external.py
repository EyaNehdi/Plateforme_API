"""Télécharge le dataset externe du lakehouse dans kafka/batch/data/ (à lancer à la main, rarement).

Les fichiers sont versionnés dans le dépôt : le batch les lit sur disque et marche sans réseau
(le jour de la démo). Ce script sert à les rafraîchir et documente d'où ils viennent.

  python kafka/batch/fetch_external.py

Sources (Licence Ouverte / Etalab 2.0) :
  - jours fériés de métropole : https://calendrier.api.gouv.fr/jours-feries/metropole.json
  - calendrier scolaire       : https://data.education.gouv.fr (jeu fr-en-calendrier-scolaire),
                                 villes des salles de concert du catalogue, années 2025-2026 et 2026-2027
"""
from __future__ import annotations

import json
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DATA = Path(__file__).resolve().parent / "data"
HOLIDAYS_URL = "https://calendrier.api.gouv.fr/jours-feries/metropole.json"
SCHOOL_URL = "https://data.education.gouv.fr/api/explore/v2.1/catalog/datasets/fr-en-calendrier-scolaire/exports/csv"
CITIES = ["Paris", "Lyon", "Lille"]
SCHOOL_YEARS = ["2025-2026", "2026-2027"]


def get(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "market-lakehouse-batch"})
    with urllib.request.urlopen(req, timeout=30) as res:
        return res.read()


def main() -> int:
    DATA.mkdir(exist_ok=True)
    holidays = json.loads(get(HOLIDAYS_URL))
    (DATA / "public_holidays.json").write_text(
        json.dumps(dict(sorted(holidays.items())), ensure_ascii=False, indent=0) + "\n", encoding="utf-8")

    where = (f"annee_scolaire in ({','.join(repr(y).replace(chr(39), chr(34)) for y in SCHOOL_YEARS)})"
             f" and location in ({','.join(repr(c).replace(chr(39), chr(34)) for c in CITIES)})")
    query = urllib.parse.urlencode({
        "select": "description,population,start_date,end_date,location,zones,annee_scolaire",
        "where": where, "order_by": "start_date,location,population", "delimiter": ";",
    })
    csv = get(f"{SCHOOL_URL}?{query}").decode("utf-8-sig")
    (DATA / "school_holidays.csv").write_text(csv.replace("\r\n", "\n"), encoding="utf-8")

    (DATA / "SOURCES.json").write_text(json.dumps({
        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "licence": "Licence Ouverte / Etalab 2.0",
        "public_holidays.json": HOLIDAYS_URL,
        "school_holidays.csv": f"{SCHOOL_URL}?{query}",
    }, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"{len(holidays)} jours fériés, {csv.count(chr(10)) - 1} périodes de vacances -> {DATA}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
