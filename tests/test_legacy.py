"""Les défauts du script hérité, prouvés par des tests (voir docs/MAINTENANCE.md)."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import psycopg
import pytest

from test_pipeline import DSN, integration

ROOT = Path(__file__).resolve().parents[1]


def load_legacy():
    spec = importlib.util.spec_from_file_location("legacy_import", ROOT / "legacy" / "import_validations_legacy.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.DSN = DSN
    return mod


@pytest.fixture()
def conn():
    c = psycopg.connect(DSN, autocommit=True)
    c.execute("DROP SCHEMA IF EXISTS legacy CASCADE")
    yield c
    c.close()


HEADER = "validation_id;validated_at;stop_id;route_id;ticket_type;device_id;depot\n"


@integration
def test_iso_dates_are_silently_dropped(conn, tmp_path, capsys):
    f = tmp_path / "export.csv"
    f.write_text(HEADER + "V1;2026-12-01 07:12:33;T1_S01;T1;Abonnement;T1-V01;Dépôt Tram\n", encoding="utf-8")
    load_legacy().main(str(f))
    assert "Import terminé" in capsys.readouterr().out                                   # il annonce un succès…
    assert conn.execute("SELECT COUNT(*) FROM legacy.validations").fetchone()[0] == 0     # …mais n'a rien chargé


@integration
def test_rerun_duplicates_rows(conn, tmp_path):
    f = tmp_path / "export.csv"
    f.write_text(HEADER + "V1;01/12/2026 07:12:33;T1_S01;T1;Abonnement;T1-V01;Dépôt Tram\n", encoding="utf-8")
    legacy = load_legacy()
    legacy.main(str(f))
    legacy.main(str(f))
    assert conn.execute("SELECT COUNT(*) FROM legacy.validations").fetchone()[0] == 2     # doublon


@integration
def test_apostrophe_breaks_concatenated_sql(conn, tmp_path):
    f = tmp_path / "export.csv"
    f.write_text(HEADER + "V1;01/12/2026 07:12:33;ARRET_D'ALBATRE;T1;Abonnement;T1-V01;Dépôt Tram\n", encoding="utf-8")
    load_legacy().main(str(f))
    assert conn.execute("SELECT COUNT(*) FROM legacy.validations").fetchone()[0] == 0     # ligne perdue sans erreur
