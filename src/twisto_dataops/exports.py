"""Data Lake (bronze / silver / gold) et exports pour Qlik Cloud.

    bronze : fichiers bruts tels que reçus (zip GTFS, JSON API, CSV / XML billettique) -> déjà écrits par chaque flux
    silver : validations nettoyées en Parquet, partitionnées par jour (lisible par Snowflake, Spark, DuckDB…)
    gold   : jeux de données publiés (MART) en Parquet + CSV, avec un manifeste (lignes, empreinte) -> Qlik Cloud
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .common import log, run_logged

GOLD_TABLES = [
    "mart.dim_date", "mart.dim_route", "mart.dim_stop", "mart.fact_validations_hour", "mart.fact_offer_day",
    "mart.mv_daily_route", "mart.dim_velolib_station", "mart.fact_velolib_status",
    "mart.v_flow_health", "mart.v_quality_latest", "mart.v_parking_relais_history",
]


def _frame(conn, sql: str) -> pd.DataFrame:
    cur = conn.execute(sql)
    frame = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    for col in frame.columns:                          # NUMERIC -> float, dates/heures -> datetime
        sample = frame[col].dropna()
        if len(sample) and type(sample.iloc[0]).__name__ == "Decimal":
            frame[col] = frame[col].astype(float)
    return frame


def export_silver(cfg: dict, conn, run_id: str) -> int:
    """staging.validations -> Parquet partitionné par jour (chaque partition est réécrite entièrement : rejouable)."""
    out = Path(cfg["datalake_dir"]) / "silver" / "validations"
    with run_logged(cfg, conn, run_id, "export_silver_parquet") as r:
        frame = _frame(conn, "SELECT validation_id, validated_at, stop_id, route_id, ticket_type, device_id, depot, "
                             "validated_at::date::text AS jour FROM staging.validations")
        if frame.empty:
            return 0
        ds.write_dataset(pa.Table.from_pandas(frame, preserve_index=False), out, format="parquet",
                         partitioning=["jour"], partitioning_flavor="hive",
                         existing_data_behavior="delete_matching")
        r.rows, r.source_file = len(frame), str(out)
    return r.rows


def export_gold(cfg: dict, conn, run_id: str) -> Path:
    """MART -> Parquet + CSV (UTF-8, séparateur ;) + manifest.json, dans un dossier daté."""
    out = Path(cfg["datalake_dir"]) / "gold" / "qlik" / f"{datetime.now():%Y-%m-%d}"
    out.mkdir(parents=True, exist_ok=True)
    manifest = {"run_id": run_id, "generated_at": datetime.now().isoformat(timespec="seconds"), "tables": {}}
    with run_logged(cfg, conn, run_id, "export_gold_qlik") as r:
        for table in GOLD_TABLES:
            exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()[0]
            if not exists:
                continue
            frame = _frame(conn, f"SELECT * FROM {table}")
            name = table.split(".")[1]
            pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), out / f"{name}.parquet")
            frame.to_csv(out / f"{name}.csv", sep=";", index=False, encoding="utf-8")
            digest = hashlib.sha256((out / f"{name}.parquet").read_bytes()).hexdigest()[:16]
            manifest["tables"][name] = {"lignes": len(frame), "colonnes": list(frame.columns), "sha256_16": digest}
            r.rows += len(frame)
            log.info("  %-28s %9d lignes", name, len(frame))
        (out / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        r.source_file = str(out)
    return out
