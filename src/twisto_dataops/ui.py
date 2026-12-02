"""Console d'exploitation (interface web Gradio) pour l'équipe Data.

    python -m twisto_dataops.ui            # http://localhost:7860  (dans Colab : lien public automatique)

Onglets : santé des flux, contrôles qualité, quarantaine, relance des flux, fréquentation,
arrêts anormaux, P+R et Vélolib, explorateur SQL en lecture seule.
"""
from __future__ import annotations

import io
import logging
from decimal import Decimal
import re
import shutil
from datetime import date, timedelta
from pathlib import Path

import gradio as gr
import pandas as pd
import plotly.express as px
import psycopg

from . import gbfs, gtfs, opendata, validations
from .common import load_config, new_run_id
from .pipeline import quality_and_publish

CFG = load_config()


def df(sql: str, params: tuple = ()) -> pd.DataFrame:
    try:
        with psycopg.connect(CFG["db"]["dsn"]) as conn:
            cur = conn.execute(sql, params)
            return _numeric(pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description]))
    except psycopg.Error as exc:
        return pd.DataFrame({"erreur": [str(exc).splitlines()[0]]})


def _numeric(frame: pd.DataFrame) -> pd.DataFrame:
    """Les NUMERIC PostgreSQL arrivent en Decimal : conversion en float pour l'affichage et les graphiques."""
    for col in frame.columns:
        sample = frame[col].dropna()
        if len(sample) and isinstance(sample.iloc[0], Decimal):
            frame[col] = frame[col].astype(float)
    return frame


# ------------------------------------------------------------------ lectures
def flows():
    health = df("SELECT flow_name AS flux, status AS statut, rows_loaded AS lignes, duration_s AS duree_s, "
                "started_at::timestamp(0) AS debut, error_msg AS erreur FROM mart.v_flow_health ORDER BY flow_name")
    hist = df("SELECT started_at::timestamp(0) AS debut, flow_name AS flux, status AS statut, rows_loaded AS lignes, "
              "run_id, LEFT(error_msg, 120) AS erreur FROM ops.run_log ORDER BY started_at DESC LIMIT 100")
    ko = int(health["statut"].isin(["KO", "SKIPPED"]).sum()) if "statut" in health else 0
    banner = "### ✅ Tous les flux sont OK" if ko == 0 else f"### ⚠️ {ko} flux en anomalie : voir le tableau"
    return banner, health, hist


def quality(run_id: str):
    runs = df("SELECT DISTINCT run_id FROM ops.quality_results ORDER BY run_id DESC LIMIT 50")
    choices = runs["run_id"].tolist() if "run_id" in runs else []
    run_id = run_id or (choices[0] if choices else "")
    table = df("SELECT check_name AS controle, severity AS gravite, status AS statut, failed_rows AS lignes_ko, "
               "details FROM ops.quality_results WHERE run_id = %s ORDER BY severity, check_name", (run_id,))
    return gr.update(choices=choices, value=run_id), table


def quarantine():
    return (df("SELECT reason AS raison, COUNT(*) AS lignes FROM ops.quarantine_validations GROUP BY 1 ORDER BY 2 DESC"),
            df("SELECT * FROM ops.quarantine_validations ORDER BY quarantined_at DESC LIMIT 200"))


def ridership(days: float):
    trend = df("SELECT * FROM analytics.daily_trend(%s)", (int(days),))
    fig1 = px.line(trend, x="jour", y=["validations", "moyenne_7j"], title="Validations par jour et moyenne mobile 7 jours",
                   labels={"value": "validations", "variable": ""}) if "jour" in trend else None
    end = date.today()
    peaks = df("SELECT * FROM analytics.peak_hours(%s, %s)", (end - timedelta(days=int(days)), end))
    fig2 = px.bar(peaks, x="heure", y="part_pct", color="mode", barmode="group",
                  title="Part des validations par heure (%)") if "heure" in peaks else None
    lines = df("SELECT * FROM analytics.load_per_trip(%s, %s)", (end - timedelta(days=int(days)), end))
    return fig1, fig2, lines


def anomalies(day: str, z: float):
    return df("SELECT * FROM analytics.stop_anomalies(%s::date, %s::numeric)", (day, z))


def mobility():
    parks = df("SELECT DISTINCT ON (parking) parking, places_libres, capacite, taux_occupation, snapshot_at::timestamp(0) "
               "FROM mart.v_parking_relais_history ORDER BY parking, snapshot_at DESC")
    velo = df("""SELECT s.name AS station, f.bikes_available AS velos, f.docks_available AS bornes_libres, f.fill_rate AS remplissage_pct
                 FROM mart.dim_velolib_station s JOIN mart.fact_velolib_status f USING (station_id)
                 WHERE f.snapshot_at = (SELECT MAX(snapshot_at) FROM mart.fact_velolib_status) ORDER BY f.bikes_available""")
    return parks, velo


READ_ONLY = re.compile(r"^\s*(select|with|explain)\b", re.I)


def run_sql(sql: str):
    """Explorateur en lecture seule : une seule requête SELECT / WITH / EXPLAIN, 10 s max, 500 lignes max."""
    sql = sql.strip().rstrip(";")
    if not READ_ONLY.match(sql) or ";" in sql:
        return pd.DataFrame({"refusé": ["Une seule requête SELECT, WITH ou EXPLAIN est autorisée."]})
    try:
        with psycopg.connect(CFG["db"]["dsn"]) as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '10s'")
            cur = conn.execute(sql)
            return _numeric(pd.DataFrame(cur.fetchmany(500), columns=[c.name for c in cur.description]))
    except psycopg.Error as exc:
        return pd.DataFrame({"erreur": [str(exc).splitlines()[0]]})


# ------------------------------------------------------------------ actions
def _capture(fn):
    """Exécute un flux et renvoie le journal produit (affiché dans l'interface)."""
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S"))
    logger = logging.getLogger("twisto")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        with psycopg.connect(CFG["db"]["dsn"], autocommit=True) as conn:
            fn(conn)
    except Exception as exc:
        buf.write(f"\n❌ {type(exc).__name__}: {exc}\n")
    finally:
        logger.removeHandler(handler)
    return buf.getvalue()


def act_gtfs():
    return _capture(lambda c: gtfs.run(CFG, c, new_run_id()))


def act_gbfs():
    return _capture(lambda c: gbfs.run(CFG, c, new_run_id()))


def act_opendata():
    return _capture(lambda c: opendata.run(CFG, c, new_run_id()))


def act_files(files):
    if not files:
        return "Déposez un ou plusieurs exports (CSV ; ou XML)."
    inbox = Path(CFG["datalake_dir"]) / "validations_inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    paths = []
    for f in files:
        src = Path(getattr(f, "name", f))
        dst = inbox / src.name
        shutil.copy(src, dst)
        paths.append(dst)

    def go(conn):
        run_id = new_run_id()
        validations.load(CFG, conn, run_id, paths)
        quality_and_publish(CFG, conn, run_id)
    return _capture(go)


# ------------------------------------------------------------------ interface
def build() -> gr.Blocks:
    with gr.Blocks(title="Twisto DataOps – Console d'exploitation") as app:
        gr.Markdown("# Twisto DataOps – Console d'exploitation\nSupervision des flux, qualité des données, relances et analyses.")

        with gr.Tab("Santé des flux"):
            banner = gr.Markdown()
            t_health = gr.Dataframe(label="Dernier passage de chaque flux", interactive=False)
            t_hist = gr.Dataframe(label="Historique des exécutions (100 dernières)", interactive=False)
            gr.Button("Actualiser").click(flows, None, [banner, t_health, t_hist])

        with gr.Tab("Contrôles qualité"):
            run_dd = gr.Dropdown(label="Exécution (run_id)", choices=[], allow_custom_value=True)
            t_q = gr.Dataframe(interactive=False)
            run_dd.change(quality, run_dd, [run_dd, t_q])
            gr.Button("Actualiser").click(lambda: quality(""), None, [run_dd, t_q])

        with gr.Tab("Quarantaine"):
            t_reasons = gr.Dataframe(label="Lignes écartées par raison", interactive=False)
            t_rows = gr.Dataframe(label="Exemples", interactive=False)
            gr.Button("Actualiser").click(quarantine, None, [t_reasons, t_rows])

        with gr.Tab("Relancer un flux"):
            gr.Markdown("Tous les chargements sont des **MERGE** : relancer un flux ne crée jamais de doublon.")
            with gr.Row():
                b1, b2, b3 = gr.Button("Offre GTFS (réel)"), gr.Button("Vélolib GBFS (réel)"), gr.Button("Open data Twisto (réel)")
            up = gr.File(label="Exports billettique à charger (CSV ; ou XML)", file_count="multiple", file_types=[".csv", ".xml"])
            b4 = gr.Button("Charger les exports", variant="primary")
            out = gr.Textbox(label="Journal d'exécution", lines=18)
            b1.click(act_gtfs, None, out)
            b2.click(act_gbfs, None, out)
            b3.click(act_opendata, None, out)
            b4.click(act_files, up, out)

        with gr.Tab("Fréquentation"):
            days = gr.Slider(7, 120, value=35, step=1, label="Période (jours)")
            p1, p2 = gr.Plot(), gr.Plot()
            t_load = gr.Dataframe(label="Charge par course et par ligne (lignes en tension = au-dessus du 90e centile)", interactive=False)
            gr.Button("Afficher").click(ridership, days, [p1, p2, t_load])

        with gr.Tab("Arrêts anormaux"):
            gr.Markdown("Arrêts dont la fréquentation s'écarte fortement des 4 mêmes jours précédents : valideur en panne, travaux, déviation…")
            with gr.Row():
                day = gr.Textbox(label="Jour (AAAA-MM-JJ)", value=str(date.today() - timedelta(days=1)))
                z = gr.Slider(1, 5, value=3, step=0.5, label="Seuil (écarts-types)")
            t_an = gr.Dataframe(interactive=False)
            gr.Button("Détecter").click(anomalies, [day, z], t_an)

        with gr.Tab("P+R et Vélolib"):
            t_p = gr.Dataframe(label="Parkings relais (dernier relevé, données réelles)", interactive=False)
            t_v = gr.Dataframe(label="Stations Vélolib (dernier relevé, données réelles)", interactive=False)
            gr.Button("Actualiser").click(mobility, None, [t_p, t_v])

        with gr.Tab("Explorateur SQL"):
            sql = gr.Code(language="sql", label="Requête (lecture seule)",
                          value="SELECT * FROM analytics.top_stops(CURRENT_DATE - 30, CURRENT_DATE, 3)")
            t_sql = gr.Dataframe(interactive=False)
            gr.Button("Exécuter", variant="primary").click(run_sql, sql, t_sql)

        app.load(flows, None, [banner, t_health, t_hist])
    return app


def main():
    import sys
    share = "--share" in sys.argv or "google.colab" in sys.modules
    build().launch(share=share, server_name="0.0.0.0")


if __name__ == "__main__":
    main()
