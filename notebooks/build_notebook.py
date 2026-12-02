"""Génère notebooks/Twisto_DataOps_Colab.ipynb (python notebooks/build_notebook.py)."""
import json
from pathlib import Path

cells = []


def md(text):
    cells.append({"cell_type": "markdown", "metadata": {}, "source": text.strip("\n")})


def code(text):
    cells.append({"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": text.strip("\n")})


md("""
# Twisto DataOps – projet complet dans Google Colab

**Fiabiliser les flux de données du réseau Twisto (Caen la Mer), de la source jusqu'au décisionnel.**
Projet personnel de Djimy Damesse NANKENG.

| Étape | Compétence de l'annonce |
|---|---|
| 1-2. Installation | PostgreSQL, Python, Git |
| 3. Tests | Code fiable et maintenable |
| 4. Démo sur données réelles | ETL/ELT, API REST, JSON, XML, Data Lake, contrôles, journalisation, alertes |
| 5. Données réelles | Intégration de nouvelles sources |
| 6. SQL avancé | Requêtes complexes, jointures, fonctions et procédures stockées |
| 7. Performance | Optimisation et diagnostic (`EXPLAIN ANALYZE`) |
| 8. API REST | Interfaces entre applications, JSON et XML |
| 9. Incident | Supervision, diagnostic, relance |
| 10. Maintenance | Reprendre un code existant et corriger les anomalies |
| 11. Data Lake et Qlik | Jeux de données pour les outils décisionnels |
| 12. Console | Supervision des flux par l'équipe Data |

> Données **réelles** : offre GTFS Twisto, Vélolib (GBFS), portail open data Twisto (arrêts, P+R en temps réel, tarifs…).
> Données **simulées** : les validations billettique (non publiques), générées à partir de l'offre réelle.

**Menu Exécution → Tout exécuter**, ou cellule par cellule (Maj + Entrée).
""")

md("## 1. Installer PostgreSQL 16 dans Colab\n`MERGE` nécessite PostgreSQL 15 ou plus : on installe la version 16 depuis le dépôt officiel.")
code("""
%%bash
set -e
echo "deb http://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" > /etc/apt/sources.list.d/pgdg.list
wget -qO- https://www.postgresql.org/media/keys/ACCC4CF8.asc | gpg --dearmor --yes -o /etc/apt/trusted.gpg.d/pgdg.gpg
apt-get -qq update > /dev/null
apt-get -qq install -y postgresql-16 > /dev/null
service postgresql start
sudo -u postgres psql -qc "CREATE USER twisto WITH PASSWORD 'twisto' SUPERUSER;" || true
sudo -u postgres psql -qc "CREATE DATABASE twisto OWNER twisto;" || true
sudo -u postgres psql -qc "CREATE DATABASE twisto_test OWNER twisto;" || true
psql --version
""")

md("## 2. Récupérer le projet\nSoit depuis GitHub (renseigner `REPO_URL`), soit en déposant `twisto-dataops.zip`.")
code("""
import os, sys, zipfile
REPO_URL = ""   # ex. "https://github.com/DJIMYDAMESSE/twisto-dataops.git"

if not os.path.exists("/content/twisto-dataops"):
    if REPO_URL:
        !git clone -q {REPO_URL} /content/twisto-dataops
    else:
        from google.colab import files
        uploaded = files.upload()                     # choisir twisto-dataops.zip
        zipfile.ZipFile(next(iter(uploaded))).extractall("/content")
%cd /content/twisto-dataops
!pip -q install -r requirements.txt

os.environ["TWISTO_DB_DSN"] = "postgresql://twisto:twisto@localhost:5432/twisto"
os.environ["PYTHONPATH"] = "src"
sys.path.insert(0, "src")
print("Projet prêt :", os.getcwd())
""")

md("## 3. Tests automatisés\nUnitaires et d'intégration sur une base de test : MERGE idempotent, quarantaine, blocage du MART, XML tronqué, défauts du code hérité…")
code("""!TWISTO_DB_DSN=postgresql://twisto:twisto@localhost:5432/twisto_test python -m pytest -q""")

md("""
## 4. Le scénario complet, sur les données réelles
1. Offre réelle Twisto (GTFS), Vélolib (GBFS), portail open data Twisto (API REST JSON).
2. 29 jours d'exports billettique simulés (CSV pour les dépôts bus, **XML** pour le dépôt tram).
3. Le dernier jour, un dépôt manque : **contrôle bloquant KO, alerte, MART non publié**.
4. Export corrigé : publication. Relance : **aucun doublon**.
5. Data Lake (Parquet) et exports pour Qlik.

`simulation.scale` (dans `config.yaml`) règle le volume : 0.3 = démo rapide.
""")
code("""
import yaml
cfg = yaml.safe_load(open("config.yaml", encoding="utf-8"))
cfg["simulation"]["scale"] = 0.3
yaml.safe_dump(cfg, open("config.yaml", "w", encoding="utf-8"), allow_unicode=True, sort_keys=False)

!python -m twisto_dataops.pipeline demo
""")

md("## 5. Explorer les données réelles")
code("""
import pandas as pd, psycopg
conn = psycopg.connect(os.environ["TWISTO_DB_DSN"], autocommit=True)
def sql(query, params=None):
    cur = conn.execute(query, params)
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])

def show(query, params=None):
    # affiche le résultat, ou un message clair si la source n'a pas encore été chargée
    try:
        display(sql(query, params))
    except psycopg.errors.UndefinedTable as exc:
        print("Pas encore chargé (source indisponible ?) :", str(exc).splitlines()[0])

display(sql("SELECT mode, COUNT(*) AS lignes FROM staging.routes GROUP BY mode"))
display(sql("SELECT (SELECT COUNT(*) FROM staging.stops) AS arrets, MIN(service_date) AS debut_offre, MAX(service_date) AS fin_offre FROM staging.service_days"))
display(sql("SELECT table_name AS vues_open_data FROM information_schema.views WHERE table_schema = 'staging' AND table_name LIKE 'v_ods_%'"))
show("SELECT * FROM staging.v_ods_arrets LIMIT 5")
""")
code("""
# Parkings relais en temps réel : relancer cette cellule plusieurs fois (quelques minutes d'écart) pour construire l'historique
!python -m twisto_dataops.pipeline opendata --only parkings_relais
show("SELECT * FROM mart.v_parking_relais_history ORDER BY snapshot_at DESC, parking LIMIT 20")
""")

md("## 6. SQL avancé\nFonctions de `sql/05_analytics.sql` : CTE, `RANK`, `LAG`, moyenne mobile, `NTILE`, `PERCENTILE_CONT`, z-score.")
code("""
d = sql("SELECT MAX(val_date) AS d FROM mart.fact_validations_hour")["d"][0]
display(sql("SELECT * FROM analytics.daily_trend(14)"))
display(sql("SELECT * FROM analytics.top_stops(%s::date - 28, %s::date, 3) LIMIT 15", (d, d)))
display(sql("SELECT * FROM analytics.load_per_trip(%s::date - 28, %s::date) LIMIT 15", (d, d)))
display(sql("SELECT * FROM analytics.stop_anomalies(%s::date)", (d,)))
""")
code("""
import plotly.express as px
peaks = sql("SELECT * FROM analytics.peak_hours(%s::date - 28, %s::date)", (d, d))
peaks["part_pct"] = peaks["part_pct"].astype(float)
px.bar(peaks, x="heure", y="part_pct", color="mode", barmode="group", title="Part des validations par heure (%)")
""")

md("## 7. Performance : mesurer, optimiser, mesurer\nMême requête, sans puis avec l'index `(depot, validated_at)`.")
code("""
q = (\"\"\"EXPLAIN (ANALYZE, BUFFERS) SELECT COUNT(*) FROM staging.validations
        WHERE depot = 'Dépôt Bus Nord' AND validated_at >= %s::date AND validated_at < %s::date + 1\"\"\")
conn.execute("DROP INDEX IF EXISTS staging.ix_val_depot_ts"); conn.execute("ANALYZE staging.validations")
print("\\n".join(r[0] for r in conn.execute(q, (d, d)).fetchall()[-6:]))
conn.execute("CREATE INDEX ix_val_depot_ts ON staging.validations (depot, validated_at)"); conn.execute("ANALYZE staging.validations")
print("\\n--- avec index ---")
print("\\n".join(r[0] for r in conn.execute(q, (d, d)).fetchall()[-6:]))
display(sql("SELECT * FROM ops.v_table_sizes LIMIT 8"))
""")

md("## 8. API REST\nL'API tourne en arrière-plan ; documentation interactive sur `/docs`.")
code("""
import threading, time, requests, uvicorn
os.environ["TWISTO_API_KEY"] = "demo-secret"
threading.Thread(target=lambda: uvicorn.run("twisto_dataops.api:app", port=8000, log_level="warning"), daemon=True).start()
time.sleep(4)
api = "http://localhost:8000"
print(requests.get(f"{api}/health").json())
display(pd.DataFrame(requests.get(f"{api}/flows").json()))
display(pd.DataFrame(requests.get(f"{api}/ridership/lines").json()).head(10))
print(requests.get(f"{api}/export/ridership.xml", params={"day": str(d)}).text[:600])
print(requests.post(f"{api}/runs/gbfs").status_code, "<- sans clé : refusé")
print(requests.post(f"{api}/runs/gbfs", headers={"X-API-Key": "demo-secret"}).json())
""")

md("## 9. Simuler un incident : un export XML tronqué\nLe total de contrôle du fichier ne correspond pas : le flux passe en **KO**, l'alerte part, rien n'est chargé.")
code("""
from pathlib import Path
src = sorted(Path("data/lake").rglob("validations_tram_*.xml"))[-1]
broken = Path("/tmp") / src.name
lines = src.read_text(encoding="utf-8").splitlines()
broken.write_text("\\n".join(lines[: len(lines) // 2] + ["</ExportValidations>"]), encoding="utf-8")
!python -m twisto_dataops.pipeline validations {broken}
display(sql("SELECT flow_name, status, error_msg FROM ops.run_log ORDER BY started_at DESC LIMIT 3"))
""")

md("## 10. Maintenance : reprendre un code existant\n`legacy/import_validations_legacy.py` affiche « Import terminé »… et ne charge rien. Explication : `docs/MAINTENANCE.md`.")
code("""
f = sorted(Path("data/lake").rglob("validations_2*.csv"))[-1]
!python legacy/import_validations_legacy.py {f}
display(sql("SELECT COUNT(*) AS lignes_chargees_par_le_script_herite FROM legacy.validations"))
!sed -n '20,45p' legacy/import_validations_legacy.py
""")

md("## 11. Data Lake et exports pour Qlik Cloud")
code("""
!find data/lake -maxdepth 3 -type d | sort | head -30
gold = sorted(Path("data/lake/gold/qlik").iterdir())[-1]
print(open(gold / "manifest.json", encoding="utf-8").read()[:800])
display(pd.read_parquet(gold / "mv_daily_route.parquet").head())
""")

md("## 12. Console d'exploitation\nOuvrir le lien public `*.gradio.live` affiché ci-dessous.")
code("""
from twisto_dataops import ui
ui.build().launch(share=True)
""")

nb = {"cells": cells, "metadata": {"colab": {"provenance": []}, "kernelspec": {"name": "python3", "display_name": "Python 3"},
                                   "language_info": {"name": "python"}}, "nbformat": 4, "nbformat_minor": 0}
out = Path(__file__).with_name("Twisto_DataOps_Colab.ipynb")
out.write_text(json.dumps(nb, ensure_ascii=False, indent=1), encoding="utf-8")
print(out)
