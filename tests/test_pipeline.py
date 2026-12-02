"""Tests de bout en bout sur une base PostgreSQL de test.

    export TWISTO_DB_DSN=postgresql://twisto:twisto@localhost:5432/twisto_test
    pytest -v
Sans base disponible, les tests d'intégration sont ignorés (les tests unitaires tournent).
"""
from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import psycopg
import pytest

from twisto_dataops import gbfs, gtfs, pipeline, validations
from twisto_dataops.common import EmptyExtract, load_config, new_run_id

from fixtures.build_fixtures import build_gbfs, build_gtfs

DSN = os.getenv("TWISTO_DB_DSN", "postgresql://twisto:twisto@localhost:5432/twisto_test")


def db_available() -> bool:
    try:
        psycopg.connect(DSN, connect_timeout=3).close()
        return True
    except Exception:
        return False


integration = pytest.mark.skipif(not db_available(), reason="PostgreSQL de test indisponible")


# ------------------------------------------------------------------ tests unitaires
def test_discover_feeds_gbfs_v2_and_v3():
    v2 = {"data": {"en": {"feeds": [{"name": "station_status", "url": "https://x/s.json"}]}}}
    v3 = {"data": {"feeds": [{"name": "station_status", "url": "https://x/s3.json"}]}}
    assert gbfs.discover_feeds(v2)["station_status"] == "https://x/s.json"
    assert gbfs.discover_feeds(v3)["station_status"] == "https://x/s3.json"


def test_depot_is_stable():
    assert validations.depot_for("T1", "Tram") == "Dépôt Tram"
    assert validations.depot_for("L1", "Bus") == validations.depot_for("L1", "Bus")


# ------------------------------------------------------------------ intégration
@pytest.fixture(scope="module")
def env(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("twisto")
    cfg = load_config()
    cfg["db"]["dsn"] = DSN
    cfg["datalake_dir"] = str(tmp / "lake")
    cfg["simulation"]["scale"] = 0.3
    conn = psycopg.connect(DSN, autocommit=True)
    for schema in ("raw", "staging", "mart", "ops"):
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    pipeline.init_db(cfg, conn)
    gtfs.run(cfg, conn, new_run_id(), str(build_gtfs(tmp / "gtfs.zip")))
    gbfs.run(cfg, conn, new_run_id(), str(build_gbfs(tmp / "gbfs")))
    yield cfg, conn, tmp
    conn.close()


@integration
def test_gtfs_loaded_and_service_days(env):
    _, conn, _ = env
    assert conn.execute("SELECT COUNT(*) FROM staging.routes").fetchone()[0] == 6
    # 11 novembre : le service de semaine est supprimé, celui du dimanche ajouté
    services = {r[0] for r in conn.execute("SELECT service_id FROM staging.service_days WHERE service_date = '2026-11-11'")}
    assert services == {"DIM"}
    assert conn.execute("SELECT COUNT(*) FROM mart.fact_offer_day").fetchone()[0] > 0


@integration
def test_gtfs_reload_is_idempotent(env):
    cfg, conn, tmp = env
    before = conn.execute("SELECT COUNT(*) FROM staging.trips").fetchone()[0]
    gtfs.run(cfg, conn, new_run_id(), str(tmp / "gtfs.zip"))
    assert conn.execute("SELECT COUNT(*) FROM staging.trips").fetchone()[0] == before


@integration
def test_validations_story(env):
    cfg, conn, tmp = env
    files = validations.simulate(cfg, conn, tmp / "export", days=29, end=date(2026, 11, 30), anomalies_on_last_day=True)
    assert len({validations.day_of(f) for f in files}) == 29
    assert any(f.suffix == ".xml" for f in files) and any(f.suffix == ".csv" for f in files)
    last = [f for f in files if validations.day_of(f) == date(2026, 11, 30)]

    run1 = new_run_id()
    validations.load(cfg, conn, run1, [f for f in files if f not in last])
    assert pipeline.quality_and_publish(cfg, conn, run1) == 0

    # Jour J incomplet : contrôle bloquant KO, MART non publié, anomalies en quarantaine
    run2 = new_run_id()
    validations.load(cfg, conn, run2, last)
    assert pipeline.quality_and_publish(cfg, conn, run2) == 1
    res = dict(conn.execute("SELECT check_name, status FROM ops.quality_results WHERE run_id = %s", (run2,)).fetchall())
    assert res["completude_validations"] == "KO"
    assert res["doublons_recus"] == "KO" and res["validations_hors_service"] == "KO"
    assert conn.execute("SELECT status FROM ops.run_log WHERE run_id = %s AND flow_name = 'publication_mart_validations'",
                        (run2,)).fetchone()[0] == "SKIPPED"
    assert conn.execute("SELECT COUNT(*) FROM mart.fact_validations_hour WHERE val_date = '2026-11-30'").fetchone()[0] == 0

    # Export corrigé : publication OK ; relance : aucun doublon
    fixed = validations.simulate(cfg, conn, tmp / "fixed", days=1, end=date(2026, 11, 30))
    run3 = new_run_id()
    validations.load(cfg, conn, run3, fixed)
    assert pipeline.quality_and_publish(cfg, conn, run3) == 0
    n = conn.execute("SELECT COUNT(*) FROM staging.validations").fetchone()[0]
    validations.load(cfg, conn, new_run_id(), fixed)
    assert conn.execute("SELECT COUNT(*) FROM staging.validations").fetchone()[0] == n
    assert conn.execute("SELECT COUNT(*) FROM mart.fact_validations_hour WHERE val_date = '2026-11-30'").fetchone()[0] > 0


@integration
def test_simulation_is_deterministic(env):
    cfg, conn, tmp = env
    a = [f.read_text(encoding="utf-8") for f in validations.simulate(cfg, conn, tmp / "a", days=1, end=date(2026, 11, 20))]
    b = [f.read_text(encoding="utf-8") for f in validations.simulate(cfg, conn, tmp / "b", days=1, end=date(2026, 11, 20))]
    assert a == b


@integration
def test_corrected_file_only_adds_missing_depot(env):
    cfg, conn, tmp = env
    bad = validations.simulate(cfg, conn, tmp / "bad", days=1, end=date(2026, 11, 29), anomalies_on_last_day=True)
    good = validations.simulate(cfg, conn, tmp / "good", days=1, end=date(2026, 11, 29))
    ids_bad = {r["validation_id"] for f in bad for r in (validations.iter_xml(f) if f.suffix == ".xml" else validations.iter_csv(f))}
    ids_good = {r["validation_id"] for f in good for r in (validations.iter_xml(f) if f.suffix == ".xml" else validations.iter_csv(f))}
    clean_bad = {i for i in ids_bad if not i.endswith(("H", "X"))}
    assert clean_bad < ids_good          # les lignes valides du fichier incomplet ont les mêmes identifiants


@integration
def test_empty_file_fails_and_is_logged(env):
    cfg, conn, tmp = env
    empty = tmp / "validations_20261201.csv"
    empty.write_text(";".join(validations.COLUMNS) + "\n", encoding="utf-8")
    run_id = new_run_id()
    with pytest.raises(EmptyExtract):
        validations.load(cfg, conn, run_id, [empty])
    status = conn.execute("SELECT status FROM ops.run_log WHERE run_id = %s", (run_id,)).fetchone()[0]
    assert status == "KO"


@integration
def test_velolib_silent_station_detected(env):
    _, conn, _ = env
    row = conn.execute("SELECT status, failed_rows FROM ops.quality_results WHERE check_name = 'velolib_stations_muettes' "
                       "ORDER BY checked_at DESC LIMIT 1").fetchone()
    assert row == ("KO", 1)


@integration
def test_truncated_xml_is_rejected(env):
    cfg, conn, tmp = env
    xml = tmp / "validations_tram_20261201.xml"
    xml.write_text('<?xml version="1.0"?><ExportValidations depot="Dépôt Tram" nb="3">'
                   '<Validation id="A" horodatage="2026-12-01T08:00:00"><Arret>T1_S01</Arret><Ligne>T1</Ligne>'
                   '<Titre>Abonnement</Titre><Valideur>T1-V01</Valideur></Validation></ExportValidations>', encoding="utf-8")
    run_id = new_run_id()
    with pytest.raises(EmptyExtract, match="tronqué"):
        validations.load(cfg, conn, run_id, [xml])
    assert conn.execute("SELECT status FROM ops.run_log WHERE run_id = %s", (run_id,)).fetchone()[0] == "KO"


# ------------------------------------------------------------------ portail open data, API, console
from twisto_dataops import opendata


class _Resp:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


class _FakeSession:
    """Simule l'API Explore v2.1 : 250 enregistrements servis par pages de 100."""
    calls = 0

    def get(self, url, params=None, timeout=None):
        _FakeSession.calls += 1
        data = [{"nom": f"Arrêt {i}", "commune": "Caen", "geo_point_2d": {"lat": 49.18, "lon": -0.37}} for i in range(250)]
        return _Resp({"total_count": 250, "results": data[params["offset"]:params["offset"] + params["limit"]]})


def test_opendata_pagination():
    records = opendata.fetch_records("https://x", "base-arret", _FakeSession())
    assert len(records) == 250 and _FakeSession.calls == 3
    assert opendata.sql_name("Places disponibles (P+R)") == "places_disponibles_p_r"
    assert opendata.infer_kinds([{"a": 1, "b": "x", "c": {"k": 1}}, {"a": None, "b": "y", "c": None}]) == \
        {"a": "numeric", "b": "text", "c": "json"}


@integration
def test_opendata_schema_drift_and_parking_history(env):
    cfg, conn, _ = env
    snap1 = [{"nom": "P+R A", "places_disponibles": 120, "capacite": 400}, {"nom": "P+R B", "places_disponibles": 15, "capacite": 300}]
    snap2 = [dict(d, places_disponibles=d["places_disponibles"] - 10, etat="ouvert") for d in snap1]
    spec = {"search": "relais", "mode": "snapshot"}
    opendata.run_dataset(cfg, conn, new_run_id(), "parkings_relais", spec, snap1)
    run2 = new_run_id()
    opendata.run_dataset(cfg, conn, run2, "parkings_relais", spec, snap2)
    assert opendata.build_parking_mart(cfg, conn, run2)
    drift = conn.execute("SELECT status, details FROM ops.quality_results WHERE run_id = %s AND check_name = 'schema_parkings_relais'",
                         (run2,)).fetchone()
    assert drift[0] == "KO" and "etat" in drift[1]
    hist = conn.execute("SELECT COUNT(*), MAX(taux_occupation) FROM mart.v_parking_relais_history").fetchone()
    assert hist[0] == 4 and float(hist[1]) == pytest.approx(98.3)


@integration
def test_api_endpoints(env, monkeypatch):
    from fastapi.testclient import TestClient
    from twisto_dataops import api
    monkeypatch.setitem(api.CFG["db"], "dsn", DSN)
    monkeypatch.setenv("TWISTO_API_KEY", "k")
    c = TestClient(api.app)
    assert c.get("/health").status_code == 200
    assert c.get("/ridership/daily", params={"days": 7}).status_code == 200
    assert c.get("/ridership/anomalies", params={"day": "2026-11-30"}).status_code == 200
    xml = c.get("/export/ridership.xml", params={"day": "2026-11-30"})
    assert xml.headers["content-type"].startswith("application/xml") and "<Frequentation" in xml.text
    assert c.get("/parkings-relais").status_code == 200
    assert c.post("/runs/gtfs").status_code == 401
    assert c.post("/runs/inconnu", headers={"X-API-Key": "k"}).status_code == 404


@integration
def test_console_sql_is_read_only(env, monkeypatch):
    from twisto_dataops import ui
    monkeypatch.setitem(ui.CFG["db"], "dsn", DSN)
    assert "refusé" in ui.run_sql("DELETE FROM ops.run_log").columns
    assert "refusé" in ui.run_sql("SELECT 1; DROP TABLE ops.run_log").columns
    assert "erreur" in ui.run_sql("WITH x AS (SELECT 1) UPDATE ops.run_log SET status = 'OK' RETURNING 1").columns
    assert ui.run_sql("SELECT COUNT(*) AS n FROM staging.routes")["n"][0] == 6
    assert type(ui.build()).__name__ == "Blocks"
