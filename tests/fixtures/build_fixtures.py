"""Génère un petit GTFS et un GBFS FICTIFS, au même format que les vrais flux.

Utilisés par les tests et la CI (pas d'accès réseau nécessaire).
Usage : python tests/fixtures/build_fixtures.py
"""
from __future__ import annotations

import csv
import io
import json
import zipfile
from pathlib import Path

HERE = Path(__file__).parent

ROUTES = [  # route_id, short, long, type, color, nb stops, interval (min), first h, last h, (lat0, lon0)
    ("T1", "T1", "Tram test T1", 0, "E2001A", 8, 8, 5, 24, (49.20, -0.40)),
    ("T2", "T2", "Tram test T2", 0, "0055A4", 6, 10, 5, 24, (49.17, -0.35)),
    ("L1", "1", "Bus test 1", 3, "2E9E5B", 7, 15, 6, 22, (49.18, -0.42)),
    ("L2", "2", "Bus test 2", 3, "F28C28", 7, 20, 6, 21, (49.22, -0.33)),
    ("L6", "3", "Bus test 3", 3, "8E44AD", 6, 30, 7, 20, (49.15, -0.38)),
    ("R31", "31", "Car régional test", 3, "5B6B7B", 5, 120, 7, 19, (49.25, -0.05)),  # hors périmètre
]
SERVICES = {"SEM": "1111100", "SAM": "0000010", "DIM": "0000001"}
FREQ = {"SEM": 1, "SAM": 1.5, "DIM": 2.5}


def rows_to_csv(header, rows) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue()


def build_gtfs(path: Path, start="20260901", end="20261231") -> Path:
    routes, stops, trips, stop_times = [], {}, [], []
    for rid, short, long_, rtype, color, nstops, every, h0, h1, (lat, lon) in ROUTES:
        routes.append([rid, "TEST", short, long_, rtype, color, "FFFFFF"])
        sids = []
        for i in range(nstops):
            sid = f"{rid}_S{i + 1:02d}"
            stops[sid] = [sid, sid, f"Arrêt {short}-{i + 1}", f"{lat + i * 0.004:.6f}", f"{lon + i * 0.005:.6f}", "0", "", "1"]
            sids.append(sid)
        for svc, factor in FREQ.items():
            step = int(every * factor)
            for k, minute in enumerate(range(h0 * 60, h1 * 60, step)):
                for direction in (0, 1):
                    tid = f"{rid}_{svc}_{direction}_{k:03d}"
                    trips.append([rid, svc, tid, long_, direction])
                    seq = sids if direction == 0 else sids[::-1]
                    for j, sid in enumerate(seq):
                        t = minute + j * 2
                        hhmmss = f"{t // 60:02d}:{t % 60:02d}:00"
                        stop_times.append([tid, hhmmss, hhmmss, sid, j + 1])
    calendar = [[s, *list(flags), start, end] for s, flags in SERVICES.items()]
    calendar_dates = [["SEM", "20261111", "2"], ["DIM", "20261111", "1"]]  # 11 novembre : service du dimanche

    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("agency.txt", rows_to_csv(["agency_id", "agency_name", "agency_url", "agency_timezone"],
                                             [["TEST", "Réseau de test", "https://example.org", "Europe/Paris"]]))
        z.writestr("routes.txt", rows_to_csv(["route_id", "agency_id", "route_short_name", "route_long_name",
                                              "route_type", "route_color", "route_text_color"], routes))
        z.writestr("stops.txt", "﻿" + rows_to_csv(["stop_id", "stop_code", "stop_name", "stop_lat", "stop_lon",
                                                        "location_type", "parent_station", "wheelchair_boarding"],
                                                       stops.values()))
        z.writestr("trips.txt", rows_to_csv(["route_id", "service_id", "trip_id", "trip_headsign", "direction_id"], trips))
        z.writestr("stop_times.txt", rows_to_csv(["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"], stop_times))
        z.writestr("calendar.txt", rows_to_csv(["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                                "saturday", "sunday", "start_date", "end_date"], calendar))
        z.writestr("calendar_dates.txt", rows_to_csv(["service_id", "date", "exception_type"], calendar_dates))
    return path


def build_gbfs(folder: Path, last_updated=1795000000) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    info = [{"station_id": f"ST{i:02d}", "name": f"Station test {i}", "lat": 49.17 + i * 0.003,
             "lon": -0.40 + i * 0.004, "capacity": 12} for i in range(1, 9)]
    status = [{"station_id": s["station_id"], "num_bikes_available": (i * 3) % 12, "num_docks_available": 12 - (i * 3) % 12,
               "is_renting": True, "last_reported": last_updated - (9000 if i == 8 else 60)} for i, s in enumerate(info, 1)]
    for name, key, data in (("station_information", "stations", info), ("station_status", "stations", status)):
        (folder / f"{name}.json").write_text(json.dumps(
            {"last_updated": last_updated, "ttl": 60, "version": "2.2", "data": {key: data}}, ensure_ascii=False), encoding="utf-8")
    return folder


if __name__ == "__main__":
    print(build_gtfs(HERE / "gtfs_test.zip"))
    print(build_gbfs(HERE / "gbfs_test"))
