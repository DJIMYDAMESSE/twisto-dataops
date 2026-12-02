"""Orchestrateur en ligne de commande.

    python -m twisto_dataops.pipeline init-db
    python -m twisto_dataops.pipeline gtfs [--file GTFS_twisto.zip]
    python -m twisto_dataops.pipeline gbfs [--dir dossier_json]
    python -m twisto_dataops.pipeline simulate --days 35 [--anomalies]
    python -m twisto_dataops.pipeline validations FICHIER.csv [FICHIER.csv ...]
    python -m twisto_dataops.pipeline opendata    # API REST du portail open data Twisto (réel)
    python -m twisto_dataops.pipeline export      # Data Lake silver (Parquet) + exports gold pour Qlik
    python -m twisto_dataops.pipeline snowflake   # optionnel : MART -> Snowflake
    python -m twisto_dataops.pipeline demo        # le scénario complet de l'entretien
    python -m twisto_dataops.pipeline status      # santé des flux et derniers contrôles
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from . import exports, gbfs, gtfs, opendata, validations
from .common import ROOT, alert, connect, load_config, log, new_run_id, report_checks, run_checks, run_logged, run_sql_file


def setup_logging(cfg):
    """Console + fichier journal tournant (logs/twisto.log, 10 fichiers de 5 Mo)."""
    from logging.handlers import RotatingFileHandler
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        console = logging.StreamHandler()
        console.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S"))
        root.addHandler(console)
    log_dir = ROOT / "logs"
    log_dir.mkdir(exist_ok=True)
    fh = RotatingFileHandler(log_dir / "twisto.log", maxBytes=5_000_000, backupCount=10, encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(fh)


def init_db(cfg, conn):
    for f in sorted((ROOT / "sql").glob("0*.sql")):
        log.info("SQL %s", f.name)
        run_sql_file(conn, f)


def quality_and_publish(cfg, conn, run_id: str) -> int:
    """Contrôles qualité, puis publication du MART uniquement si aucun contrôle BLOQUANT n'est KO."""
    blocking = run_checks(cfg, conn, run_id)
    report_checks(cfg, conn, run_id)
    flow = "publication_mart_validations"
    if blocking:
        conn.execute("""INSERT INTO ops.run_log (run_id, flow_name, ended_at, rows_loaded, status, error_msg)
                        VALUES (%s, %s, now(), 0, 'SKIPPED', %s)
                        ON CONFLICT (run_id, flow_name) DO UPDATE SET status = 'SKIPPED', ended_at = now(),
                           error_msg = EXCLUDED.error_msg""",
                     (run_id, flow, f"{blocking} contrôle(s) bloquant(s) en échec"))
        alert(cfg, "MART fréquentation NON publié",
              f"{blocking} contrôle(s) bloquant(s) en échec pour le run {run_id}. Voir ops.quality_results.")
    else:
        with run_logged(cfg, conn, run_id, flow) as r:
            conn.execute("CALL mart.refresh_validations(%s)", (run_id,))
            conn.execute("CALL mart.refresh_mv()")
            r.rows = conn.execute("SELECT COUNT(*) FROM mart.fact_validations_hour").fetchone()[0]
    return blocking


def status(conn):
    print("\n=== Santé des flux (dernier passage) ===")
    for row in conn.execute("SELECT flow_name, status, rows_loaded, duration_s, started_at::timestamp(0), "
                            "LEFT(COALESCE(error_msg, ''), 60) FROM mart.v_flow_health ORDER BY flow_name"):
        print("  {:<30} {:<8} {:>9} lignes {:>5}s  {}  {}".format(*[str(x) if x is not None else "" for x in row]))
    print("\n=== Derniers contrôles qualité ===")
    for row in conn.execute("SELECT check_name, severity, status, failed_rows FROM mart.v_quality_latest ORDER BY severity, check_name"):
        print("  {:<30} {:<8} {:<3} {:>7}".format(*row))
    print()


def demo(cfg, conn, args):
    """Le scénario présenté en entretien, de bout en bout."""
    init_db(cfg, conn)
    gtfs.run(cfg, conn, new_run_id(), args.gtfs_file)
    try:
        gbfs.run(cfg, conn, new_run_id(), args.gbfs_dir)
    except Exception as exc:  # le flux Vélolib est indépendant : son échec n'arrête pas la démo
        log.warning("GBFS ignoré pour la démo : %s", exc)
    if not args.offline:
        opendata.run(cfg, conn, new_run_id())   # chaque jeu est indépendant : un échec n'arrête pas la démo

    out = Path(cfg["datalake_dir"]) / "validations_export"
    files = validations.simulate(cfg, conn, out, days=args.days, anomalies_on_last_day=True)
    d_last = max(validations.day_of(f) for f in files)
    history = [f for f in files if validations.day_of(f) < d_last]
    last = [f for f in files if validations.day_of(f) == d_last]

    log.info("=== 1) Historique : %d fichiers (CSV + XML) sans incident ===", len(history))
    run1 = new_run_id()
    validations.load(cfg, conn, run1, history)
    quality_and_publish(cfg, conn, run1)

    log.info("=== 2) Le jour J : l'export arrive incomplet ===")
    run2 = new_run_id()
    validations.load(cfg, conn, run2, last)
    quality_and_publish(cfg, conn, run2)

    log.info("=== 3) Le dépôt renvoie un export complet : on le recharge ===")
    fixed = validations.simulate(cfg, conn, out / "corrige", days=1, end=d_last)
    before = conn.execute("SELECT COUNT(*) FROM staging.validations").fetchone()[0]
    run3 = new_run_id()
    validations.load(cfg, conn, run3, fixed)
    quality_and_publish(cfg, conn, run3)
    after = conn.execute("SELECT COUNT(*) FROM staging.validations").fetchone()[0]
    log.info("Lignes ajoutées en staging : %d (uniquement celles du dépôt manquant)", after - before)

    log.info("=== 4) Relance du même fichier : le MERGE n'ajoute aucun doublon ===")
    run4 = new_run_id()
    validations.load(cfg, conn, run4, fixed)
    again = conn.execute("SELECT COUNT(*) FROM staging.validations").fetchone()[0]
    log.info("Lignes en staging avant / après relance : %d / %d", after, again)

    log.info("=== 5) Data Lake (Parquet) et exports pour Qlik ===")
    run5 = new_run_id()
    exports.export_silver(cfg, conn, run5)
    log.info("Exports gold : %s", exports.export_gold(cfg, conn, run5))
    status(conn)


def main(argv=None):
    p = argparse.ArgumentParser(prog="twisto_dataops", description="Fiabiliser les flux de données Twisto jusqu'au décisionnel")
    p.add_argument("--config")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init-db")
    g = sub.add_parser("gtfs"); g.add_argument("--file")
    b = sub.add_parser("gbfs"); b.add_argument("--dir")
    s = sub.add_parser("simulate"); s.add_argument("--days", type=int, default=35); s.add_argument("--anomalies", action="store_true")
    v = sub.add_parser("validations"); v.add_argument("files", nargs="+")
    v.add_argument("--archive", action="store_true", help="déplace les fichiers traités dans le Data Lake (bronze)")
    d = sub.add_parser("demo"); d.add_argument("--days", type=int, default=29)
    d.add_argument("--gtfs-file"); d.add_argument("--gbfs-dir")
    d.add_argument("--offline", action="store_true", help="sans appel au portail open data")
    o = sub.add_parser("opendata"); o.add_argument("--only", nargs="*")
    sub.add_parser("export")
    sub.add_parser("snowflake")
    sub.add_parser("status")
    args = p.parse_args(argv)

    cfg = load_config(args.config)
    setup_logging(cfg)
    with connect(cfg) as conn:
        if args.cmd == "init-db":
            init_db(cfg, conn)
        elif args.cmd == "gtfs":
            gtfs.run(cfg, conn, new_run_id(), args.file)
        elif args.cmd == "gbfs":
            gbfs.run(cfg, conn, new_run_id(), args.dir)
        elif args.cmd == "simulate":
            validations.simulate(cfg, conn, Path(cfg["datalake_dir"]) / "validations_export", args.days,
                                 anomalies_on_last_day=args.anomalies)
        elif args.cmd == "validations":
            import glob
            import shutil
            # Windows ne développe pas les jokers (*) : on le fait ici
            files = sorted({Path(p) for f in args.files for p in (glob.glob(f) if any(c in f for c in "*?") else [f])})
            if not files:
                log.warning("Aucun fichier à charger : %s", args.files)
                return 0
            run_id = new_run_id()
            validations.load(cfg, conn, run_id, files)
            blocking = quality_and_publish(cfg, conn, run_id)
            if args.archive:
                dest = Path(cfg["datalake_dir"]) / "bronze" / "validations" / run_id
                dest.mkdir(parents=True, exist_ok=True)
                for f in files:
                    shutil.move(str(f), dest / f.name)
                log.info("Fichiers archivés dans %s", dest)
            return 1 if blocking else 0
        elif args.cmd == "opendata":
            opendata.run(cfg, conn, new_run_id(), args.only)
        elif args.cmd == "export":
            run_id = new_run_id()
            exports.export_silver(cfg, conn, run_id)
            exports.export_gold(cfg, conn, run_id)
        elif args.cmd == "snowflake":
            from . import snowflake_sync
            snowflake_sync.sync(cfg, conn, new_run_id())
        elif args.cmd == "demo":
            demo(cfg, conn, args)
        elif args.cmd == "status":
            status(conn)
    return 0


if __name__ == "__main__":
    sys.exit(main())
