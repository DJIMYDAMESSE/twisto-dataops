"""Flux GBFS : disponibilité RÉELLE des stations Vélolib (API publique, licence ODbL).

API REST JSON -> Data Lake -> raw.gbfs_* (JSONB) -> staging (MERGE) -> mart.
"""
from __future__ import annotations

import json
from pathlib import Path

from .common import report_checks, run_checks, EmptyExtract, http_get, log, run_logged, save_to_lake, to_json

FEEDS = ("station_information", "station_status")


def discover_feeds(gbfs_index: dict, lang: str = "fr") -> dict[str, str]:
    """GBFS 2.x : data.<langue>.feeds ; GBFS 3.x : data.feeds."""
    data = gbfs_index.get("data", {})
    feeds = data.get("feeds") or (data.get(lang) or next(iter(data.values()), {})).get("feeds", [])
    return {f["name"]: f["url"] for f in feeds}


def run(cfg: dict, conn, run_id: str, local_dir: str | None = None) -> int:
    with run_logged(cfg, conn, run_id, "gbfs_velolib") as r:
        payloads = {}
        if local_dir:
            for feed in FEEDS:
                payloads[feed] = json.loads((Path(local_dir) / f"{feed}.json").read_text(encoding="utf-8"))
            r.source_file = str(local_dir)
        else:
            index = http_get(cfg["sources"]["gbfs_url"]).json()
            urls = discover_feeds(index)
            for feed in FEEDS:
                if feed not in urls:
                    raise EmptyExtract(f"Flux GBFS absent de l'index : {feed}")
                resp = http_get(urls[feed])
                payloads[feed] = resp.json()
                r.source_file = str(save_to_lake(cfg, "gbfs", f"{feed}.json", resp.content, run_id).parent)

        with conn.transaction():
            for feed, payload in payloads.items():
                stations = payload.get("data", {}).get("stations", [])
                if not stations:
                    raise EmptyExtract(f"{feed} : aucune station")
                conn.execute(f"INSERT INTO raw.gbfs_{feed} (payload, run_id) VALUES (%s::jsonb, %s)",
                             (to_json(payload), run_id))
                log.info("  %-20s %8d stations", feed, len(stations))
                r.rows += len(stations)
            conn.execute("CALL staging.load_gbfs(%s)", (run_id,))
            conn.execute("CALL mart.refresh_velolib()")
    run_checks(cfg, conn, run_id)
    report_checks(cfg, conn, run_id)
    return r.rows
