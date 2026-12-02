"""Flux GTFS : offre théorique RÉELLE du réseau Twisto (open data, licence ODbL).

Source -> Data Lake (zip brut) -> raw.gtfs_* (COPY) -> staging (MERGE) -> mart (dimensions + offre).
"""
from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path

from .common import report_checks, run_checks, EmptyExtract, http_get, log, run_logged, save_to_lake

# fichier GTFS -> (table RAW, colonnes conservées)
GTFS_FILES = {
    "routes.txt": ("raw.gtfs_routes", ["route_id", "agency_id", "route_short_name", "route_long_name",
                                       "route_type", "route_color", "route_text_color"]),
    "stops.txt": ("raw.gtfs_stops", ["stop_id", "stop_code", "stop_name", "stop_lat", "stop_lon",
                                     "location_type", "parent_station", "wheelchair_boarding"]),
    "trips.txt": ("raw.gtfs_trips", ["route_id", "service_id", "trip_id", "trip_headsign", "direction_id"]),
    "stop_times.txt": ("raw.gtfs_stop_times", ["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"]),
    "calendar.txt": ("raw.gtfs_calendar", ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                           "saturday", "sunday", "start_date", "end_date"]),
    "calendar_dates.txt": ("raw.gtfs_calendar_dates", ["service_id", "date", "exception_type"]),
}
REQUIRED = ("routes.txt", "stops.txt", "trips.txt", "stop_times.txt")


def copy_csv(conn, table: str, columns: list[str], fh, run_id: str) -> int:
    """Charge un CSV GTFS dans une table RAW via COPY (rapide), colonnes absentes = NULL."""
    reader = csv.DictReader(fh)
    if reader.fieldnames:
        reader.fieldnames = [c.strip().lstrip("﻿") for c in reader.fieldnames]
    n = 0
    with conn.cursor() as cur:
        with cur.copy(f"COPY {table} ({', '.join(columns)}, run_id) FROM STDIN") as cp:
            for row in reader:
                cp.write_row([(row.get(c) or "").strip() for c in columns] + [run_id])
                n += 1
    return n


def run(cfg: dict, conn, run_id: str, local_file: str | None = None) -> int:
    with run_logged(cfg, conn, run_id, "gtfs_twisto") as r:
        if local_file:
            content = Path(local_file).read_bytes()
            r.source_file = str(local_file)
        else:
            content, errors = None, []
            for url in [cfg["sources"]["gtfs_url"], *cfg["sources"].get("gtfs_fallback_urls", [])]:
                try:
                    log.info("Téléchargement GTFS : %s", url)
                    content = http_get(url, timeout=120).content
                    break
                except Exception as exc:          # on essaie la source de secours
                    errors.append(f"{url} -> {type(exc).__name__}")
                    log.warning("  échec, source suivante : %s", exc)
            if content is None:
                raise ConnectionError("Toutes les sources GTFS ont échoué : " + " | ".join(errors))
            r.source_file = str(save_to_lake(cfg, "gtfs", "GTFS_twisto.zip", content, run_id))

        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            names = {Path(n).name: n for n in zf.namelist()}
            missing = [f for f in REQUIRED if f not in names]
            if missing:
                raise EmptyExtract(f"Fichiers GTFS manquants : {missing}")
            with conn.transaction():
                for fname, (table, cols) in GTFS_FILES.items():
                    if fname not in names:
                        continue
                    with zf.open(names[fname]) as raw:
                        n = copy_csv(conn, table, cols, io.TextIOWrapper(raw, encoding="utf-8-sig"), run_id)
                    if fname in REQUIRED and n == 0:
                        raise EmptyExtract(f"{fname} est vide")
                    log.info("  %-20s %8d lignes -> %s", fname, n, table)
                    r.rows += n
                conn.execute("CALL staging.load_gtfs(%s)", (run_id,))
                conn.execute("CALL mart.refresh_reference()")
    run_checks(cfg, conn, run_id)
    report_checks(cfg, conn, run_id)
    return r.rows
