"""Validations billettique.

ATTENTION : les validations réelles ne sont pas publiques. Ce module SIMULE un export
billettique quotidien (CSV) à partir de l'offre RÉELLE (courses GTFS par ligne et par heure,
arrêts réellement desservis). Les volumes, dépôts et titres sont fictifs.
Le chargement, lui, est exactement celui d'un vrai flux : fichier -> raw (COPY) -> staging (MERGE).
"""
from __future__ import annotations

import csv
import hashlib
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape, quoteattr
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from .common import EmptyExtract, log, run_logged

XML_DEPOTS = ("Dépôt Tram",)   # le système du dépôt tram exporte en XML, les dépôts bus en CSV
COLUMNS = ["validation_id", "validated_at", "stop_id", "route_id", "ticket_type", "device_id", "depot"]
TICKETS = (["Abonnement", "Ticket 1 voyage", "Ticket 24h", "Scolaire", "Solidaire"], [0.48, 0.22, 0.08, 0.15, 0.07])
# Profil de demande horaire (pointes du matin et du soir), appliqué en plus de l'offre réelle
HOUR_FACTOR = {0: 0.25, 1: 0.2, 5: 0.3, 6: 0.8, 7: 1.6, 8: 1.5, 9: 0.9, 10: 0.7, 11: 0.75, 12: 0.95, 13: 0.9,
               14: 0.75, 15: 0.9, 16: 1.3, 17: 1.6, 18: 1.35, 19: 0.9, 20: 0.6, 21: 0.45, 22: 0.35, 23: 0.3}
DOW_FACTOR = {1: 1.0, 2: 1.02, 3: 0.97, 4: 1.03, 5: 1.05, 6: 0.72, 7: 0.38}


def depot_for(route_id: str, mode: str) -> str:
    if mode == "Tram":
        return "Dépôt Tram"
    return "Dépôt Bus Nord" if int(hashlib.md5(route_id.encode()).hexdigest(), 16) % 2 else "Dépôt Bus Sud"


def eligible_routes(conn, cfg: dict) -> pd.DataFrame:
    """Lignes dont >= 80 % des arrêts sont dans le périmètre (exclut les lignes régionales du fichier)."""
    q = cfg["quality"]
    rows = conn.execute("""
        SELECT r.route_id, r.mode
        FROM staging.routes r JOIN staging.route_stops rs USING (route_id) JOIN staging.stops s USING (stop_id)
        GROUP BY r.route_id, r.mode
        HAVING AVG(CASE WHEN s.stop_lat BETWEEN %s AND %s AND s.stop_lon BETWEEN %s AND %s THEN 1 ELSE 0 END) >= 0.8
        ORDER BY r.route_id
    """, (q["lat_min"], q["lat_max"], q["lon_min"], q["lon_max"])).fetchall()
    return pd.DataFrame(rows, columns=["route_id", "mode"])


def simulate(cfg: dict, conn, out_dir: Path, days: int, end: date | None = None,
             anomalies_on_last_day: bool = False, seed: int = 42) -> list[Path]:
    """Écrit un fichier CSV par jour, comme un export billettique quotidien."""
    sim = cfg["simulation"]
    max_day = conn.execute("SELECT MAX(service_date) FROM staging.service_days").fetchone()[0]
    if max_day is None:
        raise EmptyExtract("Aucun jour de service : chargez d'abord le GTFS")
    end = min(end or date.today() - timedelta(days=1), max_day)
    start = end - timedelta(days=days - 1)

    routes = eligible_routes(conn, cfg)
    offer = pd.DataFrame(conn.execute("""
        SELECT t.route_id, sd.service_date, (split_part(t.first_departure, ':', 1)::INT %% 24) AS hour, COUNT(*) AS trips
        FROM staging.trips t JOIN staging.service_days sd USING (service_id)
        WHERE sd.service_date BETWEEN %s AND %s
        GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""", (start, end)).fetchall(), columns=["route_id", "service_date", "hour", "trips"])
    offer = offer.merge(routes, on="route_id")
    stops = pd.DataFrame(conn.execute("SELECT route_id, stop_id, nb_passages FROM staging.route_stops ORDER BY 1, 2").fetchall(),
                         columns=["route_id", "stop_id", "w"])
    stops_by_route = {r: (g["stop_id"].to_numpy(), (g["w"] / g["w"].sum()).to_numpy()) for r, g in stops.groupby("route_id")}
    if offer.empty:
        raise EmptyExtract(f"Aucune course entre {start} et {end}")

    out_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for day, g in offer.groupby("service_date"):
        rng = np.random.default_rng([seed, day.toordinal()])   # un jour = toujours le même contenu
        per_trip = np.where(g["mode"].eq("Tram"), sim["validations_per_trip_tram"], sim["validations_per_trip_bus"])
        hour_f = g["hour"].map(lambda h: HOUR_FACTOR.get(h, 0.5)).to_numpy()
        lam = g["trips"].to_numpy() * per_trip * hour_f * DOW_FACTOR[day.isoweekday()] * sim["scale"]
        counts = rng.poisson(lam)
        parts = []
        for (route_id, mode, hour), n in zip(g[["route_id", "mode", "hour"]].itertuples(index=False, name=None), counts):
            if n == 0 or route_id not in stops_by_route:
                continue
            s_ids, s_w = stops_by_route[route_id]
            parts.append(pd.DataFrame({
                "stop_id": rng.choice(s_ids, n, p=s_w),
                "route_id": route_id,
                "sec": hour * 3600 + rng.integers(0, 3600, n),
                "ticket_type": rng.choice(TICKETS[0], n, p=TICKETS[1]),
                "device_id": [f"{route_id}-V{v:02d}" for v in rng.integers(1, 12, n)],
                "depot": depot_for(route_id, mode)}))
        df = pd.concat(parts, ignore_index=True)
        df["validated_at"] = (pd.Timestamp(day) + pd.to_timedelta(df["sec"], unit="s")).dt.strftime("%Y-%m-%d %H:%M:%S")
        df["validation_id"] = [f"V{day:%Y%m%d}{i:07d}" for i in range(len(df))]
        df = df[COLUMNS]

        if anomalies_on_last_day and day == end:
            df = inject_anomalies(df, rng)
        xml_part = df[df["depot"].isin(XML_DEPOTS)]
        csv_part = df[~df["depot"].isin(XML_DEPOTS)]
        path = out_dir / f"validations_{day:%Y%m%d}.csv"
        csv_part.to_csv(path, index=False, sep=";", quoting=csv.QUOTE_MINIMAL)
        files.append(path)
        if len(xml_part):
            xpath = out_dir / f"validations_tram_{day:%Y%m%d}.xml"
            write_xml(xml_part, xpath, XML_DEPOTS[0], day)
            files.append(xpath)
        log.info("  %s : %8d validations simulées (CSV %d + XML %d)", day, len(df), len(csv_part), len(xml_part))
    return files


def write_xml(df: pd.DataFrame, path: Path, depot: str, day) -> None:
    """Format « éditeur » : un total de contrôle (nb) permet de vérifier que le fichier est complet."""
    with open(path, "w", encoding="utf-8") as fh:
        fh.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        fh.write(f'<ExportValidations depot={quoteattr(depot)} date="{day:%Y-%m-%d}" version="2.1" nb="{len(df)}">\n')
        for r in df.itertuples(index=False):
            fh.write(f'  <Validation id={quoteattr(r.validation_id)} horodatage="{r.validated_at.replace(" ", "T")}">'
                     f"<Arret>{escape(r.stop_id)}</Arret><Ligne>{escape(r.route_id)}</Ligne>"
                     f"<Titre>{escape(r.ticket_type)}</Titre><Valideur>{escape(r.device_id)}</Valideur></Validation>\n")
        fh.write("</ExportValidations>\n")


def iter_xml(path: Path):
    """Lecture en flux (iterparse) : mémoire constante même pour un très gros fichier."""
    depot, expected, n = None, None, 0
    for event, el in ET.iterparse(path, events=("start", "end")):
        if event == "start" and el.tag == "ExportValidations":
            depot, expected = el.get("depot"), el.get("nb")
        elif event == "end" and el.tag == "Validation":
            n += 1
            yield {"validation_id": el.get("id", ""), "validated_at": el.get("horodatage", ""),
                   "stop_id": el.findtext("Arret", ""), "route_id": el.findtext("Ligne", ""),
                   "ticket_type": el.findtext("Titre", ""), "device_id": el.findtext("Valideur", ""), "depot": depot or ""}
            el.clear()
    if depot is None:
        raise EmptyExtract(f"{path.name} : balise racine ExportValidations absente")
    if expected is not None and int(expected) != n:
        raise EmptyExtract(f"{path.name} : fichier tronqué ({n} validations lues, {expected} annoncées)")


def iter_csv(path: Path):
    with open(path, encoding="utf-8") as fh:
        reader = csv.DictReader(fh, delimiter=";")
        missing = set(COLUMNS) - set(reader.fieldnames or [])
        if missing:
            raise EmptyExtract(f"{path.name} : colonnes manquantes {missing}")
        yield from reader


def day_of(path: Path):
    from datetime import datetime
    return datetime.strptime(path.stem.split("_")[-1], "%Y%m%d").date()


def inject_anomalies(df: pd.DataFrame, rng) -> pd.DataFrame:
    """Scénario d'incident « lundi 8 h » : un dépôt absent, des doublons, des lignes incohérentes."""
    df = df[df["depot"] != "Dépôt Bus Sud"]                                   # export d'un dépôt manquant
    dup = df.sample(frac=0.003, random_state=1)                              # doublons
    off = df.sample(200, random_state=2).copy()                              # hors heures de service
    off["validated_at"] = off["validated_at"].str[:11] + "03:" + off["validated_at"].str[14:]
    off["validation_id"] = off["validation_id"] + "H"
    bad = df.sample(150, random_state=3).copy()                              # arrêt inconnu
    bad["stop_id"] = "ARRET_INCONNU"
    bad["validation_id"] = bad["validation_id"] + "X"
    log.warning("  Anomalies injectées : dépôt Bus Sud absent, %d doublons, 200 hors service, 150 arrêts inconnus", len(dup))
    return pd.concat([df, dup, off, bad], ignore_index=True)


def load(cfg: dict, conn, run_id: str, files: list[Path]) -> int:
    with run_logged(cfg, conn, run_id, "validations_billettique") as r:
        r.source_file = ", ".join(p.name for p in files)[:500]
        with conn.transaction():
            for path in files:
                n = 0
                rows = iter_xml(path) if path.suffix.lower() == ".xml" else iter_csv(path)
                with conn.cursor() as cur, cur.copy(f"COPY raw.validations ({', '.join(COLUMNS)}, run_id) FROM STDIN") as cp:
                    for row in rows:
                        cp.write_row([row[c] for c in COLUMNS] + [run_id])
                        n += 1
                if n == 0:
                    raise EmptyExtract(f"{path.name} est vide")
                r.rows += n
            q = cfg["quality"]
            conn.execute("CALL staging.load_validations(%s, %s, %s)", (run_id, q["offhours_start"], q["offhours_end"]))
    return r.rows
