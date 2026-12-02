"""API REST : expose les données fiabilisées aux autres applications (interfaces inter-applicatives).

    uvicorn twisto_dataops.api:app --port 8000     -> documentation interactive : http://localhost:8000/docs

Lecture : santé des flux, contrôles, fréquentation, arrêts, Vélolib, P+R (JSON), export XML.
Écriture : POST /runs/{flux} relance un flux (protégé par la clé X-API-Key = variable TWISTO_API_KEY).
"""
from __future__ import annotations

import os
from datetime import date, timedelta
from xml.sax.saxutils import escape, quoteattr

import psycopg
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Query
from fastapi.responses import Response
from psycopg.rows import dict_row

from . import gbfs, gtfs, opendata
from .common import load_config, new_run_id

app = FastAPI(title="Twisto DataOps API", version="1.0",
              description="Données du réseau Twisto fiabilisées : flux, qualité, fréquentation, mobilités.")
CFG = load_config()


def q(sql: str, params: tuple = ()) -> list[dict]:
    with psycopg.connect(CFG["db"]["dsn"], row_factory=dict_row) as conn:
        return conn.execute(sql, params).fetchall()


@app.get("/health", tags=["supervision"])
def health():
    """État global : la base répond-elle, des flux sont-ils en anomalie ?"""
    try:
        flows = q("SELECT flow_name, status, started_at FROM mart.v_flow_health")
    except psycopg.Error as exc:
        raise HTTPException(503, f"Base indisponible : {exc}") from exc
    bad = [f["flow_name"] for f in flows if f["status"] in ("KO", "SKIPPED")]
    return {"status": "degraded" if bad else "ok", "flux_en_anomalie": bad, "nb_flux": len(flows)}


@app.get("/flows", tags=["supervision"])
def flows():
    return q("SELECT * FROM mart.v_flow_health ORDER BY flow_name")


@app.get("/runs", tags=["supervision"])
def runs(limit: int = Query(50, le=500)):
    return q("SELECT * FROM ops.run_log ORDER BY started_at DESC LIMIT %s", (limit,))


@app.get("/quality", tags=["qualité"])
def quality(run_id: str | None = None):
    if run_id:
        return q("SELECT * FROM ops.quality_results WHERE run_id = %s ORDER BY severity, check_name", (run_id,))
    return q("SELECT * FROM mart.v_quality_latest ORDER BY severity, check_name")


@app.get("/quarantine", tags=["qualité"])
def quarantine(limit: int = Query(100, le=1000)):
    return {"par_raison": q("SELECT reason, COUNT(*) AS lignes FROM ops.quarantine_validations GROUP BY 1 ORDER BY 2 DESC"),
            "exemples": q("SELECT * FROM ops.quarantine_validations ORDER BY quarantined_at DESC LIMIT %s", (limit,))}


@app.get("/ridership/daily", tags=["fréquentation"])
def ridership_daily(days: int = Query(35, ge=1, le=366)):
    return q("SELECT * FROM analytics.daily_trend(%s::int)", (days,))


@app.get("/ridership/lines", tags=["fréquentation"])
def ridership_lines(date_from: date | None = None, date_to: date | None = None):
    date_to = date_to or date.today()
    date_from = date_from or date_to - timedelta(days=30)
    return q("""SELECT route_short_name AS ligne, mode, SUM(validations) AS validations
                FROM mart.mv_daily_route WHERE val_date BETWEEN %s AND %s GROUP BY 1, 2 ORDER BY 3 DESC""",
             (date_from, date_to))


@app.get("/ridership/top-stops", tags=["fréquentation"])
def top_stops(date_from: date, date_to: date, n: int = Query(5, le=50)):
    return q("SELECT * FROM analytics.top_stops(%s, %s, %s)", (date_from, date_to, n))


@app.get("/ridership/anomalies", tags=["fréquentation"])
def anomalies(day: date, z: float = 3.0):
    """Arrêts dont la fréquentation s'écarte fortement de leurs semaines précédentes (ex. valideur en panne)."""
    return q("SELECT * FROM analytics.stop_anomalies(%s::date, %s::numeric)", (day, z))


@app.get("/stops", tags=["référentiel"])
def stops(search: str = Query("", description="Partie du nom de l'arrêt"), limit: int = Query(50, le=500)):
    return q("SELECT * FROM mart.dim_stop WHERE stop_name ILIKE %s ORDER BY stop_name LIMIT %s", (f"%{search}%", limit))


@app.get("/velolib/stations", tags=["mobilités"])
def velolib():
    return q("""SELECT s.station_id, s.name, s.lat, s.lon, s.capacity, f.bikes_available, f.docks_available,
                       f.fill_rate, f.snapshot_at
                FROM mart.dim_velolib_station s
                JOIN mart.fact_velolib_status f ON f.station_id = s.station_id
                WHERE f.snapshot_at = (SELECT MAX(snapshot_at) FROM mart.fact_velolib_status)
                ORDER BY s.name""")


@app.get("/parkings-relais", tags=["mobilités"])
def parkings():
    try:
        return q("""SELECT DISTINCT ON (parking) * FROM mart.v_parking_relais_history
                    ORDER BY parking, snapshot_at DESC""")
    except psycopg.errors.UndefinedTable:
        raise HTTPException(404, "P+R pas encore chargés (python -m twisto_dataops.pipeline opendata)")


@app.get("/export/ridership.xml", tags=["export"], response_class=Response)
def export_xml(day: date):
    """Export XML de la fréquentation d'un jour par ligne, pour une application qui consomme du XML."""
    rows = q("""SELECT route_short_name, mode, validations FROM mart.mv_daily_route
                WHERE val_date = %s ORDER BY route_short_name""", (day,))
    body = [f'<?xml version="1.0" encoding="UTF-8"?>\n<Frequentation date="{day}" nbLignes="{len(rows)}">']
    body += [f"  <Ligne code={quoteattr(r['route_short_name'])} mode={quoteattr(r['mode'])}>"
             f"<Validations>{r['validations']}</Validations></Ligne>" for r in rows]
    body.append("</Frequentation>")
    return Response("\n".join(body), media_type="application/xml")


RUNNERS = {
    "gtfs": lambda conn, run_id: gtfs.run(CFG, conn, run_id),
    "gbfs": lambda conn, run_id: gbfs.run(CFG, conn, run_id),
    "opendata": lambda conn, run_id: opendata.run(CFG, conn, run_id),
}


def _run(flow: str, run_id: str):
    with psycopg.connect(CFG["db"]["dsn"], autocommit=True) as conn:
        try:
            RUNNERS[flow](conn, run_id)
        except Exception:
            pass  # l'échec est déjà journalisé dans ops.run_log et alerté


@app.post("/runs/{flow}", tags=["supervision"], status_code=202)
def trigger(flow: str, background: BackgroundTasks, x_api_key: str = Header(default="")):
    """Relance un flux en arrière-plan ; suivre le résultat via GET /runs."""
    expected = os.getenv("TWISTO_API_KEY")
    if not expected or x_api_key != expected:
        raise HTTPException(401, "Clé X-API-Key absente ou invalide")
    if flow not in RUNNERS:
        raise HTTPException(404, f"Flux inconnu. Flux disponibles : {sorted(RUNNERS)}")
    run_id = new_run_id()
    background.add_task(_run, flow, run_id)
    return {"run_id": run_id, "flow": flow, "suivi": f"/runs?limit=10"}
