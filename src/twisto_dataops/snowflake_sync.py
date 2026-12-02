"""Synchronisation OPTIONNELLE du MART vers Snowflake (compte d'essai gratuit de 30 jours possible).

Non testé dans ce projet faute de compte : à valider. Nécessite `pip install snowflake-connector-python[pandas]`
et les variables SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_WAREHOUSE,
SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA.

    python -m twisto_dataops.pipeline snowflake
"""
from __future__ import annotations

import os

from .common import log, run_logged
from .exports import GOLD_TABLES, _frame


def sync(cfg: dict, conn, run_id: str) -> int:
    try:
        import snowflake.connector
        from snowflake.connector.pandas_tools import write_pandas
    except ImportError as exc:
        raise RuntimeError("pip install 'snowflake-connector-python[pandas]'") from exc
    params = {k: os.environ[f"SNOWFLAKE_{k.upper()}"] for k in
              ("account", "user", "password", "warehouse", "database", "schema")}
    with run_logged(cfg, conn, run_id, "sync_snowflake") as r, snowflake.connector.connect(**params) as sf:
        for table in GOLD_TABLES:
            if not conn.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()[0]:
                continue
            frame = _frame(conn, f"SELECT * FROM {table}")
            frame.columns = [c.upper() for c in frame.columns]
            name = table.split(".")[1].upper()
            # overwrite=True : remplacement complet de la table cible (rejouable)
            ok, _, nrows, _ = write_pandas(sf, frame, name, auto_create_table=True, overwrite=True)
            if not ok:
                raise RuntimeError(f"Échec d'écriture Snowflake : {name}")
            r.rows += nrows
            log.info("  Snowflake %-26s %9d lignes", name, nrows)
    return r.rows
