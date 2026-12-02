"""Connecteur API REST du portail open data Twisto (Opendatasoft, API Explore v2.1) - données RÉELLES.

- Pagination (limit / offset) avec reprises automatiques, repli sur l'export complet au-delà de 10 000 lignes.
- Stockage brut en JSONB (raw.ods_records), un enregistrement par ligne.
- Vues staging typées générées automatiquement à partir des champs reçus.
- Détection de changement de schéma (champ ajouté / supprimé) -> contrôle qualité.
- Jeux « référence » (on garde la dernière version) et « instantané » (historique, ex. P+R temps réel).
"""
from __future__ import annotations

import re
import unicodedata

from .common import EmptyExtract, http_session, log, report_checks, run_logged, save_to_lake, to_json

PAGE = 100          # limite de l'API par page
MAX_OFFSET = 10000  # au-delà, l'API impose l'export complet


def sql_name(name: str) -> str:
    """Nom de champ -> identifiant SQL sûr (minuscules, ascii, _)."""
    s = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^a-z0-9_]+", "_", s).strip("_") or "champ"
    return f"c_{s}" if s[0].isdigit() else s


def resolve_dataset(base: str, spec: dict, session) -> str:
    """Identifiant fixe, ou recherche plein texte dans le catalogue (ex. « relais »)."""
    if spec.get("id"):
        return spec["id"]
    resp = session.get(f"{base}/catalog/datasets", params={"where": f'"{spec["search"]}"', "limit": 5}, timeout=30)
    resp.raise_for_status()
    results = resp.json().get("results", [])
    if not results:
        raise EmptyExtract(f"Aucun jeu de données trouvé pour la recherche « {spec['search']} »")
    log.info("  recherche « %s » -> %s", spec["search"], results[0]["dataset_id"])
    return results[0]["dataset_id"]


def fetch_records(base: str, dataset_id: str, session) -> list[dict]:
    url = f"{base}/catalog/datasets/{dataset_id}/records"
    records, offset, total = [], 0, None
    while total is None or offset < total:
        if offset + PAGE > MAX_OFFSET:
            log.info("  > %d lignes : bascule sur l'export complet", MAX_OFFSET)
            resp = session.get(f"{base}/catalog/datasets/{dataset_id}/exports/json", timeout=120)
            resp.raise_for_status()
            return resp.json()
        resp = session.get(url, params={"limit": PAGE, "offset": offset}, timeout=60)
        resp.raise_for_status()
        body = resp.json()
        total = body.get("total_count", 0)
        page = body.get("results", [])
        if not page:
            break
        records.extend(page)
        offset += len(page)
    return records


def check_schema(conn, run_id: str, key: str, fields: set[str]) -> None:
    """Compare les champs reçus à ceux de l'exécution précédente."""
    prev = conn.execute("SELECT fields FROM ops.schema_registry WHERE dataset_key = %s", (key,)).fetchone()
    added, removed = (sorted(fields - set(prev[0])), sorted(set(prev[0]) - fields)) if prev else ([], [])
    details = None
    if added or removed:
        details = f"ajoutés : {added or '-'} ; supprimés : {removed or '-'}"
    conn.execute("SELECT ops.add_check(%s, %s, %s, 'WARNING', %s, %s)",
                 (run_id, f"schema_{key}", f"raw.ods_records/{key}", len(added) + len(removed), details))
    conn.execute("""INSERT INTO ops.schema_registry (dataset_key, fields) VALUES (%s, %s)
                    ON CONFLICT (dataset_key) DO UPDATE SET fields = EXCLUDED.fields, last_seen = now()""",
                 (key, sorted(fields)))


def build_view(conn, key: str, fields: dict[str, str], snapshot: bool) -> str:
    """Crée staging.v_ods_<key> : un champ = une colonne, typée en numérique quand toutes les valeurs le sont."""
    cols = []
    for field, kind in sorted(fields.items()):
        col = sql_name(field)
        src = f"r.payload->{_lit(field)}" if kind == "json" else f"r.payload->>{_lit(field)}"
        if kind == "numeric":
            src = f"NULLIF(r.payload->>{_lit(field)}, '')::NUMERIC"
        cols.append(f"{src} AS {col}")
    view = f"staging.v_ods_{sql_name(key)}"
    latest = "" if snapshot else (
        f"AND r.run_id = (SELECT run_id FROM raw.ods_records WHERE dataset_key = {_lit(key)} "
        "ORDER BY loaded_at DESC LIMIT 1)")
    conn.execute(f"DROP VIEW IF EXISTS {view} CASCADE")
    conn.execute(f"""CREATE VIEW {view} AS
        SELECT r.loaded_at AS snapshot_at, r.run_id, {', '.join(cols)}
        FROM raw.ods_records r WHERE r.dataset_key = {_lit(key)} {latest}""")
    return view


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def infer_kinds(records: list[dict]) -> dict[str, str]:
    """json si objet/liste, numeric si toutes les valeurs non nulles sont des nombres, sinon text."""
    values: dict[str, list] = {}
    for rec in records:
        for k, v in rec.items():
            values.setdefault(k, [])
            if v is not None:
                values[k].append(v)
    kinds = {}
    for k, vals in values.items():
        if any(isinstance(v, (dict, list)) for v in vals):
            kinds[k] = "json"
        elif vals and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
            kinds[k] = "numeric"
        else:
            kinds[k] = "text"
    return kinds


def run_dataset(cfg: dict, conn, run_id: str, key: str, spec: dict, records: list[dict] | None = None) -> int:
    base = cfg["opendata"]["base_url"]
    with run_logged(cfg, conn, run_id, f"ods_{key}") as r:
        session = http_session()
        if records is None:
            dataset_id = resolve_dataset(base, spec, session)
            records = fetch_records(base, dataset_id, session)
            r.source_file = str(save_to_lake(cfg, f"opendata/{key}", f"{dataset_id}.json", to_json(records).encode(), run_id))
        else:
            r.source_file = "fourni (test)"
        if not records:
            raise EmptyExtract(f"{key} : 0 enregistrement")
        with conn.transaction():
            with conn.cursor() as cur, cur.copy("COPY raw.ods_records (dataset_key, payload, run_id) FROM STDIN") as cp:
                for rec in records:
                    cp.write_row([key, to_json(rec), run_id])
            kinds = infer_kinds(records)
            check_schema(conn, run_id, key, set(kinds))
            view = build_view(conn, key, kinds, snapshot=spec.get("mode") == "snapshot")
        r.rows = len(records)
        log.info("  %-20s %6d enregistrements -> %s", key, len(records), view)
    return r.rows


PARKING_PATTERNS = {
    "name": r"(^|_)(nom|name|libelle|lib|parking)($|_)",
    "free": r"(dispo|libre|free|available|vacant)",
    "capacity": r"(capacit|total|nb_?places|places_?total|max)",
}


def build_parking_mart(cfg: dict, conn, run_id: str) -> bool:
    """Historique d'occupation des P+R : détecte les champs (ou les lit dans config.yaml) et crée la vue MART."""
    cols = [r[0] for r in conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'staging' "
        "AND table_name = 'v_ods_parkings_relais' ORDER BY ordinal_position")]
    if not cols:
        return False
    forced = cfg["opendata"].get("parking_fields") or {}
    found = {}
    for role, pattern in PARKING_PATTERNS.items():
        if forced.get(role):
            found[role] = sql_name(forced[role])
            continue
        cands = [c for c in cols if re.search(pattern, c) and c not in found.values()
                 and c not in ("snapshot_at", "run_id")]
        found[role] = cands[0] if cands else None
    missing = [k for k, v in found.items() if not v]
    conn.execute("SELECT ops.add_check(%s, 'mapping_parkings_relais', 'staging.v_ods_parkings_relais', 'WARNING', %s, %s)",
                 (run_id, len(missing), f"champs à préciser dans config.yaml (opendata.parking_fields) : {missing} ; "
                                        f"colonnes disponibles : {cols}" if missing else f"détection : {found}"))
    if missing:
        log.warning("  P+R : champs non détectés %s -> renseigner opendata.parking_fields", missing)
        return False
    conn.execute("DROP VIEW IF EXISTS mart.v_parking_relais_history")
    conn.execute(f"""CREATE VIEW mart.v_parking_relais_history AS
        SELECT snapshot_at, {found['name']}::TEXT AS parking,
               {found['free']}::NUMERIC AS places_libres, {found['capacity']}::NUMERIC AS capacite,
               ROUND(100 * (1 - {found['free']}::NUMERIC / NULLIF({found['capacity']}::NUMERIC, 0)), 1) AS taux_occupation
        FROM staging.v_ods_parkings_relais""")
    log.info("  P+R : mart.v_parking_relais_history créée (%s)", found)
    return True


def run(cfg: dict, conn, run_id: str, only: list[str] | None = None) -> dict[str, int]:
    """Charge tous les jeux configurés ; l'échec d'un jeu n'empêche pas les autres."""
    out = {}
    for key, spec in cfg["opendata"]["datasets"].items():
        if only and key not in only:
            continue
        try:
            out[key] = run_dataset(cfg, conn, run_id, key, spec)
        except Exception as exc:  # déjà journalisé KO + alerte par run_logged
            log.warning("  %s ignoré : %s", key, exc)
            out[key] = -1
    if out.get("parkings_relais", -1) > 0:
        build_parking_mart(cfg, conn, run_id)
    report_checks(cfg, conn, run_id)
    return out
