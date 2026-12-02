# Twisto DataOps

**Fiabiliser les flux de données d'un réseau de transport, de la source jusqu'au décisionnel.**

Projet personnel de Djimy Damesse NANKENG, construit sur les **données ouvertes réelles du réseau Twisto** (Caen la Mer).
Il s'exécute entièrement dans **Google Colab** (`notebooks/Twisto_DataOps_Colab.ipynb`) ou sur un poste Windows / Linux.

---

## Le problème

> Lundi, 8 h. Le tableau de bord de fréquentation affiche une chute de 30 % sur dimanche.
> En réalité, l'export billettique d'un dépôt n'est jamais arrivé, et aucun traitement ne l'a signalé.

Plus un réseau a de services (tram, bus, vélos, P+R, transport à la demande), plus il a de flux, et plus le risque
d'**incident silencieux** augmente : traitement qui charge 0 ligne, doublons après relance, format qui change.

## Architecture

```
 SOURCES (réelles sauf billettique)      INGESTION                 POSTGRESQL                                   RESTITUTION
 ─────────────────────────────────      ─────────                 ──────────                                   ───────────
 GTFS Twisto (zip CSV)        ──┐                                  raw ──► staging ──► mart ──► analytics     Power BI / Qlik Cloud
 Vélolib GBFS (API JSON)      ──┤      Python (ou Talend)          (brut)  (MERGE,     (publié si   (SQL        API REST (JSON / XML)
 Open data Twisto (API JSON)  ──┼──►   reprises, pagination,  ──►           quarantaine) contrôles OK) avancé)    Console web d'exploitation
 Billettique bus (CSV)        ──┤      contrôle des fichiers                                                     Snowflake (optionnel)
 Billettique tram (XML)       ──┘              │                    ops : journal d'exécution · contrôles qualité · schémas · alertes Teams / e-mail
                                               └──► Data Lake : bronze (fichiers bruts) · silver (Parquet par jour) · gold (exports Qlik)
```

## Les compétences de l'annonce, et où les voir

| Compétence demandée | Dans le projet |
|---|---|
| **SQL avancé** : requêtes complexes, jointures, procédures stockées | `sql/02_staging.sql` (procédures `MERGE` + quarantaine), `sql/03_quality.sql`, `sql/05_analytics.sql` (CTE, `RANK`, `LAG`, moyenne mobile, `NTILE`, `PERCENTILE_CONT`, z-score) |
| **Optimisation et diagnostic de performances** | `sql/06_performance.sql`, `docs/PERFORMANCE.md` : `EXPLAIN ANALYZE` mesuré, de 39,6 ms à 0,34 ms ; index BRIN ; vue matérialisée |
| **Python** : traitements, automatisation, gestion des erreurs | `src/twisto_dataops/` : reprises HTTP, exceptions journalisées, `COPY`, CLI, fichier journal tournant |
| **ETL/ELT** : conception, développement, débogage | raw → staging → mart, rechargement ciblé, rejouable ; guide Talend équivalent |
| **API REST, JSON, XML** | Consommation : GTFS, GBFS, portail open data (pagination). Production : `api.py` (FastAPI) ; lecture XML en flux (`iterparse`) et export XML |
| **Interfaces entre applications** | API REST (lecture + relance de flux sécurisée par clé), exports Parquet / CSV, procédures appelables depuis Talend |
| **Data Lake, nouvelles sources** | `exports.py` (bronze / silver / gold) ; connecteur open data générique : ajouter une source = une ligne dans `config.yaml` |
| **Supervision, journalisation, alertes** | `ops.run_log`, `ops.quality_results`, alertes Teams / e-mail, console web, `GET /health` |
| **Maintenance corrective, reprise de l'existant** | `legacy/` + `docs/MAINTENANCE.md` + `tests/test_legacy.py` : 7 défauts d'un script hérité, diagnostiqués et corrigés |
| **Qualité, cohérence, traçabilité** | 8 contrôles + contrôles de schéma ; MART bloqué si contrôle bloquant KO ; `run_id` sur chaque ligne ; quarantaine motivée |
| **Jeux de données pour Qlik Cloud** | `data/lake/gold/qlik/<date>/` : Parquet + CSV + `manifest.json` |
| **Snowflake** | `sql/snowflake/` (MERGE + `QUALIFY`), `snowflake_sync.py` (optionnel, à valider sur un compte d'essai) |
| **SQL Server / Oracle / PostgreSQL** | PostgreSQL 16 (testé) ; variante T-SQL `sql/sqlserver/` (à valider) |
| **Git, versionnement, déploiement** | CI GitHub Actions, `CHANGELOG.md`, scripts SQL idempotents, `docs/DEPLOIEMENT.md` |
| **Windows Server** | `scripts/*.bat` + Planificateur de tâches (`schtasks`), jokers gérés, archivage des fichiers traités |
| **Talend** | `talend/GUIDE_TALEND.md` : les mêmes flux, composant par composant |
| **Documentation d'exploitation** | `docs/FICHE_EXPLOITATION.md` : diagnostic en 4 requêtes, relance, escalade |

## Les données

| Donnée | Statut | Source | Format |
|---|---|---|---|
| Offre théorique Twisto : lignes, arrêts, courses, calendriers | **Réelle** | Portail open data Twisto, repli transport.data.gouv.fr | GTFS (zip de CSV) |
| Disponibilité des stations Vélolib | **Réelle**, temps réel | API GBFS | JSON |
| Stations bus / tram, couleurs des lignes, points de vente, tarifs, autopartage | **Réelles** | API Explore v2.1 de data.twisto.fr | JSON paginé |
| Disponibilité des parkings relais | **Réelle**, temps réel, historisée | API Explore v2.1 de data.twisto.fr | JSON |
| Validations billettique | **Simulées** | Générées à partir de l'offre réelle (courses par ligne et par heure, arrêts desservis, pointes horaires) | CSV (bus) et XML (tram) |

Les validations réelles ne sont pas publiques. Le simulateur produit des exports réalistes dans leur forme ;
les volumes, les dépôts et les titres sont fictifs. Le chargement, lui, est celui d'un vrai flux.

## Démarrage

### Dans Google Colab (recommandé)

1. Ouvrir `notebooks/Twisto_DataOps_Colab.ipynb` dans Colab (depuis GitHub, ou *Fichier → Importer un notebook*).
2. *Exécution → Tout exécuter*. À l'étape 2, déposer `twisto-dataops.zip` (ou renseigner l'URL de votre dépôt GitHub).
3. La dernière cellule affiche le lien public de la console d'exploitation.

### Sur un poste (Windows ou Linux)

```bash
docker compose up -d                       # PostgreSQL 16 (ou installateur PostgreSQL pour Windows)
python -m venv .venv && .venv\Scripts\activate          # Linux : source .venv/bin/activate
pip install -r requirements.txt
set PYTHONPATH=src                                       # Linux : export PYTHONPATH=src

python -m twisto_dataops.pipeline demo     # scénario complet sur les données réelles
python -m twisto_dataops.ui                # console d'exploitation : http://localhost:7860
uvicorn twisto_dataops.api:app             # API : http://localhost:8000/docs
```

### Commandes

```bash
python -m twisto_dataops.pipeline init-db | gtfs | gbfs | opendata [--only parkings_relais]
python -m twisto_dataops.pipeline simulate --days 35 [--anomalies]
python -m twisto_dataops.pipeline validations [--archive] "exports/validations_*.csv" "exports/validations_tram_*.xml"
python -m twisto_dataops.pipeline export | snowflake | status
```

## Le scénario `demo`

1. Charge l'offre réelle (GTFS), Vélolib et le portail open data.
2. Simule 29 jours d'exports billettique ; le **dernier jour**, l'export du « Dépôt Bus Sud » manque et le fichier contient
   des doublons, des validations à 3 h du matin et des arrêts inconnus.
3. **Historique** : chargé, contrôlé, publié.
4. **Jour J** : contrôle de complétude KO → alerte, **MART non publié**, anomalies en quarantaine, doublons absorbés.
5. **Export corrigé** : publié ; seules les lignes manquantes sont ajoutées.
6. **Relance** du même fichier : aucun doublon.
7. Data Lake silver (Parquet) et exports gold pour Qlik.

## Structure

```
sql/01_schemas.sql … 06_performance.sql   schémas, procédures de chargement, contrôles, MART, analyses, performance
sql/snowflake/  sql/sqlserver/            variantes Snowflake et T-SQL
src/twisto_dataops/
  common.py        configuration, HTTP avec reprises, journal d'exécution, alertes Teams / e-mail
  gtfs.py          offre réelle (sources de secours)        gbfs.py        Vélolib temps réel
  opendata.py      portail open data : pagination, vues auto, schéma, P+R historisés
  validations.py   exports billettique CSV / XML (simulés), chargement, quarantaine
  pipeline.py      orchestrateur en ligne de commande      exports.py     Data Lake et exports Qlik
  api.py           API REST (FastAPI)                       ui.py          console d'exploitation (Gradio)
  snowflake_sync.py  synchronisation optionnelle vers Snowflake
legacy/            script hérité volontairement défectueux (exercice de maintenance)
tests/             17 cas : unitaires, intégration PostgreSQL, défauts du code hérité
notebooks/         notebook Google Colab (et son générateur)
talend/  powerbi/  docs/  scripts/        guides Talend et Power BI, documentation, scripts Windows Server
```

## Contrôles qualité

| Contrôle | Gravité | Règle |
|---|---|---|
| `completude_validations` | **Bloquant** | Validations par dépôt et par jour ≥ 70 % de la moyenne des 4 mêmes jours précédents |
| `doublons_recus` | Avertissement | Doublons dans le fichier reçu (absorbés par le MERGE) |
| `validations_hors_service` | Avertissement | Validations entre 2 h et 5 h → quarantaine |
| `validations_referentiel` | Avertissement | Arrêt ou ligne inconnu, horodatage illisible → quarantaine |
| `arrets_hors_perimetre`, `arrets_sans_coordonnees` | Avertissement | Cohérence géographique du référentiel GTFS |
| `velolib_hors_perimetre`, `velolib_stations_muettes` | Avertissement | Stations hors zone, ou silencieuses depuis plus de 2 h |
| `schema_<source>` | Avertissement | Champ ajouté ou supprimé par une API depuis le dernier passage |
| `mapping_parkings_relais` | Avertissement | Champs P+R non reconnus : à préciser dans `config.yaml` |

En plus : fichier vide, colonnes manquantes ou XML tronqué (total de contrôle) → flux **KO**, rien n'est chargé.

## Tests

```bash
TWISTO_DB_DSN=postgresql://twisto:twisto@localhost:5432/twisto_test pytest -v
```

## Limites, et ce que je ferais ensuite

- **Ponctualité** : brancher le flux temps réel SIRI de Twisto pour comparer horaires prévus et réalisés.
- **Snowflake et SQL Server** : les variantes sont écrites mais pas exécutées ici ; à valider sur un compte d'essai ou SQL Server Express.
- **Orchestration** : Planificateur de tâches Windows (fourni), Talend, ou Airflow si le nombre de flux grandit.

## Licence des données

Données Twisto et Vélolib : © Twisto / Caen la Mer, licence **ODbL** (bases dérivées à partager sous la même licence).
