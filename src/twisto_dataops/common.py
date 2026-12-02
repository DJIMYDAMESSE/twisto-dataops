"""Briques communes : configuration, connexion, journal d'exécution, alertes, Data Lake, HTTP."""
from __future__ import annotations

import json
import logging
import os
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import requests
import yaml
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = Path(__file__).resolve().parents[2]
log = logging.getLogger("twisto")


class EmptyExtract(Exception):
    """Un extrait vide est une erreur, pas un succès."""


# ------------------------------------------------------------------ configuration
def load_config(path: str | os.PathLike | None = None) -> dict:
    path = Path(path or os.getenv("TWISTO_CONFIG", ROOT / "config.yaml"))
    cfg = yaml.safe_load(path.read_text(encoding="utf-8"))
    cfg["db"]["dsn"] = os.getenv("TWISTO_DB_DSN", cfg["db"]["dsn"])
    cfg["datalake_dir"] = str((ROOT / cfg["datalake_dir"]).resolve()) if not os.path.isabs(cfg["datalake_dir"]) else cfg["datalake_dir"]
    return cfg


def connect(cfg: dict) -> psycopg.Connection:
    return psycopg.connect(cfg["db"]["dsn"], autocommit=True)


def run_sql_file(conn: psycopg.Connection, path: Path) -> None:
    conn.execute(path.read_text(encoding="utf-8"))


def new_run_id() -> str:
    return f"{datetime.now():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


# ------------------------------------------------------------------ HTTP robuste
def http_session(total: int = 3, backoff: float = 2.0) -> requests.Session:
    s = requests.Session()
    retry = Retry(total=total, backoff_factor=backoff, status_forcelist=(429, 500, 502, 503, 504),
                  allowed_methods=("GET",))
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    s.headers["User-Agent"] = "twisto-dataops/1.0 (projet de démonstration)"
    return s


def http_get(url: str, timeout: int = 60) -> requests.Response:
    resp = http_session().get(url, timeout=timeout)
    resp.raise_for_status()
    if not resp.content:
        raise EmptyExtract(f"Réponse vide : {url}")
    return resp


# ------------------------------------------------------------------ Data Lake (fichiers bruts)
def save_to_lake(cfg: dict, source: str, name: str, content: bytes, run_id: str) -> Path:
    folder = Path(cfg["datalake_dir"]) / source / f"{datetime.now():%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{run_id}_{name}"
    path.write_bytes(content)
    return path


# ------------------------------------------------------------------ alertes
def alert(cfg: dict, title: str, message: str) -> None:
    """Toujours dans les logs ; en plus sur Teams si TEAMS_WEBHOOK_URL est défini."""
    log.error("ALERTE - %s : %s", title, message)
    send_mail(cfg, title, message)
    webhook = os.getenv("TEAMS_WEBHOOK_URL") or cfg.get("alerts", {}).get("teams_webhook_url")
    if webhook:
        try:
            requests.post(webhook, json={"text": f"**{title}**\n\n{message}"}, timeout=10)
        except requests.RequestException as exc:  # l'alerte ne doit jamais faire planter le flux
            log.warning("Envoi Teams impossible : %s", exc)


def send_mail(cfg: dict, title: str, message: str) -> None:
    """E-mail si alerts.smtp_host est renseigné (mot de passe : variable SMTP_PASSWORD)."""
    a = cfg.get("alerts", {})
    if not a.get("smtp_host") or not a.get("mail_to"):
        return
    import smtplib
    from email.message import EmailMessage
    msg = EmailMessage()
    msg["Subject"], msg["From"], msg["To"] = f"[Twisto DataOps] {title}", a.get("mail_from", a["mail_to"]), a["mail_to"]
    msg.set_content(message)
    try:
        with smtplib.SMTP(a["smtp_host"], int(a.get("smtp_port", 587)), timeout=15) as s:
            s.starttls()
            if os.getenv("SMTP_PASSWORD"):
                s.login(a.get("smtp_user", msg["From"]), os.environ["SMTP_PASSWORD"])
            s.send_message(msg)
    except Exception as exc:  # l'alerte ne doit jamais faire planter le flux
        log.warning("Envoi e-mail impossible : %s", exc)


# ------------------------------------------------------------------ journal d'exécution
class Run:
    def __init__(self, conn, run_id: str, flow: str):
        self.conn, self.run_id, self.flow = conn, run_id, flow
        self.rows = 0
        self.source_file: str | None = None


@contextmanager
def run_logged(cfg: dict, conn: psycopg.Connection, run_id: str, flow: str):
    """Chaque exécution de flux laisse une trace dans ops.run_log : RUNNING -> OK / KO."""
    conn.execute(
        """INSERT INTO ops.run_log (run_id, flow_name, status) VALUES (%s, %s, 'RUNNING')
           ON CONFLICT (run_id, flow_name) DO UPDATE SET started_at = now(), status = 'RUNNING',
              ended_at = NULL, error_msg = NULL""", (run_id, flow))
    run = Run(conn, run_id, flow)
    t0 = time.perf_counter()
    try:
        yield run
    except Exception as exc:
        conn.execute("""UPDATE ops.run_log SET ended_at = now(), status = 'KO', rows_loaded = %s,
                        source_file = %s, error_msg = %s WHERE run_id = %s AND flow_name = %s""",
                     (run.rows, run.source_file, f"{type(exc).__name__}: {exc}"[:2000], run_id, flow))
        alert(cfg, f"Flux {flow} en échec", f"run {run_id} : {type(exc).__name__}: {exc}")
        raise
    else:
        conn.execute("""UPDATE ops.run_log SET ended_at = now(), status = 'OK', rows_loaded = %s,
                        source_file = %s WHERE run_id = %s AND flow_name = %s""",
                     (run.rows, run.source_file, run_id, flow))
        log.info("%s OK : %s lignes en %.1f s (run %s)", flow, run.rows, time.perf_counter() - t0, run_id)


def to_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def run_checks(cfg: dict, conn, run_id: str) -> int:
    """Lance les contrôles qualité SQL ; renvoie le nombre de contrôles BLOQUANTS en échec."""
    q = cfg["quality"]
    return conn.execute("SELECT ops.run_quality_checks(%s::text, %s::numeric, %s::numeric, %s::numeric, %s::numeric, %s::numeric)",
                        (run_id, q["min_ratio"], q["lat_min"], q["lat_max"], q["lon_min"], q["lon_max"])).fetchone()[0]


def report_checks(cfg: dict, conn, run_id: str) -> None:
    """Affiche les contrôles et alerte sur ceux en échec."""
    ko, blocking = [], False
    for name, sev, status, n, details in conn.execute(
            "SELECT check_name, severity, status, failed_rows, details FROM ops.quality_results "
            "WHERE run_id = %s ORDER BY severity, check_name", (run_id,)):
        log.info("  contrôle %-28s %-8s %-3s %6s", name, sev, status, n)
        if status == "KO":
            blocking |= sev == "BLOCKING"
            ko.append(f"{name} ({sev}) : {n} ligne(s)" + (f" - {details[:200]}" if details else ""))
    # Les avertissements sont visibles dans le tableau de bord ; l'alerte est réservée au bloquant
    # (sauf si alerts.on_warning: true dans config.yaml) pour éviter la fatigue d'alerte.
    if ko and (blocking or cfg.get("alerts", {}).get("on_warning")):
        alert(cfg, f"Contrôles qualité en échec (run {run_id})", "\n".join(ko))
